"""
rbac.yaml 的加载与判定（唯一授权依据）

三条 fail-close 规则（写在代码里，不靠注释约束）
────────────────────────────────────────────────
1. **文件读不到 ≠ 全放行**：用内置的安全默认值 + 大声告警。
   机器人由 launchd KeepAlive 拉起，这里如果直接抛异常会变成崩溃循环，
   所以是「降级到最窄权限」而不是「拒绝启动」。
2. **tools: [] 就是空集合**：不做「空=全部」的便利解释。
   想全放行必须显式写 ``["*"]``。（旧代码 config.json 的 allowTools: []
   正是被当成「全部」，70 个工具才因此全暴露。）
3. **未知角色 / 非法角色名 → default_role（guest）**，绝不回落到 owner。

热加载：每次判定前按 mtime 检查文件，改完策略不用重启机器人。
"""

from __future__ import annotations

import fnmatch
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from botcore.paths import get_paths

__all__ = ["RolePolicy", "RbacConfig", "load", "get"]


@dataclass(frozen=True)
class RolePolicy:
    """一个角色能做什么。"""

    name: str
    description: str = ""
    tools: tuple[str, ...] = ()          # MCP 工具名通配；空 = 无 MCP 工具
    local_tools: tuple[str, ...] = ()    # 机器人内置工具（不走网关）
    max_tool_calls: int = 6              # 单条消息最多调几次工具
    msgs_per_hour: int = 60
    tokens_per_day: int = 0             # 每人每日 token 估算上限；0 = 不限
    can_admin: bool = False              # 能用 /grant /revoke /pending
    allow_acp_brain: bool = False        # ACP 大脑 = DSH 全权，风险最高


@dataclass(frozen=True)
class ToolMeta:
    """工具的数据域与风险等级。

    scope 决定「这个工具碰的是谁的数据」，和角色白名单是两条独立的轴：

    - ``owner``     用 owner 的凭据（邮箱、Notion），**只有 owner 能用**
    - ``principal`` 按调用者隔离（自己的提醒），需要后端按人分区
    - ``public``    无私有数据（知识库、搜索）
    """

    scope: str = "owner"
    risk: str = "low"
    pattern: str = ""


@dataclass(frozen=True)
class EffectivePolicy:
    """角色基线 + 用户覆盖后的最终权限（gate 与大脑共用）。

    字段与 :class:`RolePolicy` 对齐，可以原地替换，大脑侧不需要改。
    """

    role: str
    description: str = ""
    tools: tuple[str, ...] = ()
    local_tools: tuple[str, ...] = ()
    max_tool_calls: int = 6
    msgs_per_hour: int = 60
    tokens_per_day: int = 0
    can_admin: bool = False
    allow_acp_brain: bool = False
    allow: tuple[str, ...] = ()          # 按人额外放行
    deny: tuple[str, ...] = ()           # 按人显式拒绝（优先级最高）
    expires: float | None = None         # 覆盖的到期时间（None = 永久）
    source: str = "role"
    expired: bool = False                # 覆盖已过期（仅用于解释）


@dataclass
class RbacConfig:
    default_role: str = "guest"
    owners: tuple[str, ...] = ()
    roles: dict[str, RolePolicy] = field(default_factory=dict)
    confirm_patterns: tuple[str, ...] = ()
    confirm_ttl: int = 300
    budget: dict[str, Any] = field(default_factory=dict)
    source: str = "builtin"
    warnings: tuple[str, ...] = ()
    #: 数据域表；为空表示「未启用数据域」，行为与旧版一致
    tools_meta: tuple[ToolMeta, ...] = ()
    #: 按人覆盖：channel:principal → {role, allow, deny, limits, expires}
    users: dict[str, dict[str, Any]] = field(default_factory=dict)
    #: principal 域签名令牌开关（P3）。关/缺省 = scope=principal 的工具对非 owner
    #: 按旧白名单行为放行、不注入令牌 —— 飞书的 v1 配置完全不受影响。
    principal_tokens: bool = False
    #: 自助申请的限流参数（/request 用）
    requests: dict[str, Any] = field(default_factory=dict)

    @property
    def enforce_scope(self) -> bool:
        """是否启用数据域硬边界。

        刻意做成「显式开启」：旧配置（飞书）没有 tools_meta，就完全保持原行为，
        不会因为升级 botcore 而突然丢掉邮件权限。
        """
        return bool(self.tools_meta)

    # ── 查询 ────────────────────────────────────────────────
    def role(self, name: str) -> RolePolicy:
        """取角色策略；未知角色一律落到 default_role。"""
        policy = self.roles.get(name)
        if policy is not None:
            return policy
        return self.roles.get(self.default_role, RolePolicy(name=self.default_role))

    def meta(self, tool_name: str) -> ToolMeta | None:
        """工具的数据域；按最具体（最长）的通配匹配。

        返回 None 表示「表里没登记」，由 gate 按 fail-closed 处理。
        """
        lowered = tool_name.lower()
        best: ToolMeta | None = None
        for m in self.tools_meta:
            if fnmatch.fnmatch(lowered, m.pattern.lower()):
                if best is None or len(m.pattern) > len(best.pattern):
                    best = m
        return best

    def effective(self, role_name: str, principal_key: str = "",
                  extra_allow: tuple[str, ...] = ()) -> EffectivePolicy:
        """角色基线 + 按人覆盖 + 运行时临时授权 → 最终权限。

        覆盖过期后整段失效（回落到角色），绝不「过期了还留一点」。
        extra_allow 来自 grants.db（24 小时临时授权），只增不删：
        用户的 deny 和角色白名单照常先判，所以临时授权不可能越过既有拒绝。
        """
        base = self.role(role_name)
        override = self.users.get(principal_key) or {}
        expired = False
        if override.get("expires"):
            try:
                expired = time.time() > float(override["expires"])
            except (TypeError, ValueError):
                expired = False
        if expired:
            override = {}

        role = str(override.get("role") or base.name)
        if role not in self.roles:
            role = base.name
        policy = self.role(role)
        limits = override.get("limits") or {}
        return EffectivePolicy(
            role=role,
            description=policy.description,
            tools=policy.tools,
            local_tools=policy.local_tools,
            max_tool_calls=int(limits.get("max_tool_calls") or policy.max_tool_calls),
            msgs_per_hour=int(limits.get("msgs_per_hour") or policy.msgs_per_hour),
            tokens_per_day=policy.tokens_per_day,
            can_admin=policy.can_admin,
            allow_acp_brain=policy.allow_acp_brain,
            allow=tuple(str(x) for x in (override.get("allow") or [])) + tuple(extra_allow),
            deny=tuple(str(x) for x in (override.get("deny") or [])),
            expires=float(override["expires"]) if override.get("expires") else None,
            source="user" if override else "role",
            expired=expired,
        )

    def allows(self, eff: EffectivePolicy, tool_name: str) -> bool:
        """最终允许判定：deny 优先，其次角色通配 + 个人放行。"""
        lowered = tool_name.lower()
        if any(fnmatch.fnmatch(lowered, p.lower()) for p in eff.deny):
            return False
        return any(
            fnmatch.fnmatch(lowered, p.lower()) for p in (*eff.tools, *eff.allow)
        )

    def local_allows(self, eff: EffectivePolicy, tool_name: str) -> bool:
        return tool_name in eff.local_tools

    def tool_allowed(self, role_name: str, tool_name: str) -> bool:
        return self.allows(self.effective(role_name), tool_name)

    def is_sensitive(self, tool_name: str) -> bool:
        """是否属于「必须二次确认」的写/删/发送类工具。"""
        lowered = tool_name.lower()
        return any(fnmatch.fnmatch(lowered, p.lower()) for p in self.confirm_patterns)

    def matched_pattern(self, role_name: str, tool_name: str) -> str:
        """返回命中的通配（给审计日志用，方便回溯是哪条规则放行的）。"""
        lowered = tool_name.lower()
        for p in self.role(role_name).tools:
            if fnmatch.fnmatch(lowered, p.lower()):
                return p
        return ""

    # ── 预算 ────────────────────────────────────────────────
    @property
    def max_tokens_per_day(self) -> int:
        return int(self.budget.get("max_estimated_tokens_per_day") or 0)

    @property
    def circuit_open_seconds(self) -> int:
        return int(self.budget.get("circuit_open_seconds") or 600)

    @property
    def max_pending_per_principal(self) -> int:
        return int(self.budget.get("max_pending_per_principal") or 3)

    # ── 自助申请（/request）的限流 ────────────────────────────
    @property
    def requests_enabled(self) -> bool:
        return bool(self.requests.get("enabled", True))

    @property
    def requests_per_day(self) -> int:
        return int(self.requests.get("per_day") or 3)

    @property
    def requests_max_pending(self) -> int:
        return int(self.requests.get("max_pending") or 2)

    @property
    def requests_ttl_seconds(self) -> float:
        return float(self.requests.get("default_ttl_hours") or 24) * 3600

    @property
    def requests_max_ttl_hours(self) -> float:
        return float(self.requests.get("max_ttl_hours") or 168)


# ── 内置默认（rbac.yaml 缺失/损坏时用） ──────────────────────
_BUILTIN: dict[str, Any] = {
    "version": 1,
    "default_role": "guest",
    "owners": [],
    "roles": {
        "owner": {
            "description": "内置兜底：全工具（写/删仍需确认）",
            "tools": ["*"],
            "local_tools": ["usage", "whoami"],
            "max_tool_calls": 12,
            "msgs_per_hour": 300,
            "can_admin": True,
            "allow_acp_brain": False,
        },
        "trusted": {
            "description": "内置兜底：只给知识库检索",
            "tools": [],
            "local_tools": [],
            "max_tool_calls": 6,
            "msgs_per_hour": 100,
            "can_admin": False,
            "allow_acp_brain": False,
        },
        "guest": {
            "description": "内置兜底：纯对话",
            "tools": [],
            "local_tools": [],
            "max_tool_calls": 2,
            "msgs_per_hour": 20,
            "can_admin": False,
            "allow_acp_brain": False,
        },
    },
    "confirm_patterns": ["*delete*", "*trash*", "*remove*", "*send*", "*move*", "*patch*", "*update*"],
    "confirm_ttl_seconds": 300,
    "budget": {
        "max_estimated_tokens_per_day": 2000000,
        "circuit_open_seconds": 600,
        "max_pending_per_principal": 3,
    },
}


def _parse_tools_meta(raw: Any, warns: list[str]) -> tuple[ToolMeta, ...]:
    """解析 tools_meta。支持两种写法：

        tools_meta:
          "email_*": { scope: owner, risk: high }

        tools_meta:
          - { pattern: "email_*", scope: owner }
    """
    out: list[ToolMeta] = []
    if not raw:
        return ()
    items: list[tuple[str, dict[str, Any]]] = []
    if isinstance(raw, dict):
        items = [(str(k), v or {}) for k, v in raw.items()]
    elif isinstance(raw, list):
        for entry in raw:
            if isinstance(entry, dict) and entry.get("pattern"):
                items.append((str(entry["pattern"]), entry))
    for pattern, spec in items:
        scope = str(spec.get("scope") or "owner").lower()
        if scope not in ("owner", "principal", "public"):
            warns.append(f"tools_meta[{pattern}] 的 scope={scope!r} 非法，按 owner 处理")
            scope = "owner"
        out.append(ToolMeta(scope=scope, risk=str(spec.get("risk") or "low"), pattern=pattern))
    return tuple(out)


def _parse_users(raw: Any, warns: list[str]) -> dict[str, dict[str, Any]]:
    """解析按人覆盖；expires 接受 ISO8601 字符串，解析失败就忽略并告警。"""
    out: dict[str, dict[str, Any]] = {}
    if not isinstance(raw, dict):
        return out
    for key, spec in raw.items():
        if not isinstance(spec, dict):
            continue
        entry = dict(spec)
        expires = entry.get("expires")
        if isinstance(expires, str) and expires:
            try:
                from datetime import datetime

                entry["expires"] = datetime.fromisoformat(expires).timestamp()
            except ValueError:
                warns.append(f"users[{key}].expires={expires!r} 不是合法 ISO8601，已忽略")
                entry.pop("expires", None)
        out[str(key)] = entry
    return out


def _parse(raw: dict[str, Any], source: str, warns: list[str]) -> RbacConfig:
    roles: dict[str, RolePolicy] = {}
    for name, spec in (raw.get("roles") or {}).items():
        spec = spec or {}
        roles[name] = RolePolicy(
            name=name,
            description=str(spec.get("description") or ""),
            tools=tuple(str(t) for t in (spec.get("tools") or [])),
            local_tools=tuple(str(t) for t in (spec.get("local_tools") or [])),
            max_tool_calls=int(spec.get("max_tool_calls") or 6),
            msgs_per_hour=int(spec.get("msgs_per_hour") or 60),
            tokens_per_day=int(spec.get("tokens_per_day") or 0),
            can_admin=bool(spec.get("can_admin")),
            allow_acp_brain=bool(spec.get("allow_acp_brain")),
        )

    default_role = str(raw.get("default_role") or "guest")
    if default_role not in roles:
        warns.append(f"default_role={default_role!r} 在 roles 里不存在，已回落到 guest")
        default_role = "guest" if "guest" in roles else (next(iter(roles), "guest"))

    if not raw.get("confirm_patterns"):
        warns.append("confirm_patterns 为空：所有写/删/发送类工具将不再需要二次确认")

    return RbacConfig(
        default_role=default_role,
        owners=tuple(str(o) for o in (raw.get("owners") or [])),
        roles=roles,
        confirm_patterns=tuple(str(p) for p in (raw.get("confirm_patterns") or [])),
        confirm_ttl=int(raw.get("confirm_ttl_seconds") or 300),
        budget=dict(raw.get("budget") or {}),
        source=source,
        warnings=tuple(warns),
        tools_meta=_parse_tools_meta(raw.get("tools_meta"), warns),
        users=_parse_users(raw.get("users"), warns),
        principal_tokens=bool(raw.get("principal_tokens")),
        requests=dict(raw.get("requests") or {}),
    )


def load(path: Path | None = None) -> RbacConfig:
    """读 rbac.yaml。任何异常都降级到内置最小权限策略。"""
    p = path or get_paths().rbac
    warns: list[str] = []
    try:
        import yaml  # venv 里有 PyYAML；系统 python3 没有，所以这里是可选依赖

        raw = yaml.safe_load(Path(p).read_text(encoding="utf-8")) or {}
        if not isinstance(raw, dict):
            raise ValueError("rbac.yaml 顶层不是映射")
        if not raw.get("roles"):
            raise ValueError("rbac.yaml 没有 roles 段")
        return _parse(raw, str(p), warns)
    except FileNotFoundError:
        warns.append(f"找不到 {p}，已使用内置最小权限策略（guest 无任何工具）")
    except Exception as exc:  # noqa: BLE001
        warns.append(f"rbac.yaml 解析失败（{type(exc).__name__}: {exc}），已使用内置最小权限策略")
    return _parse(_BUILTIN, "builtin", warns)


# ── 热加载缓存 ──────────────────────────────────────────────
#: 按 (路径, mtime) 缓存：测试会切换 BotPaths，只按 mtime 会串配置
_cache: tuple[str, float, RbacConfig] | None = None


def get(path: Path | None = None) -> RbacConfig:
    """带 mtime 检查的读取：改完 rbac.yaml 下一句消息就生效。"""
    global _cache
    p = path or get_paths().rbac
    try:
        mtime = p.stat().st_mtime
    except OSError:
        mtime = -1.0
    key = str(p)
    if _cache is not None and _cache[0] == key and _cache[1] == mtime:
        return _cache[2]
    cfg = load(p)
    _cache = (key, mtime, cfg)
    return cfg


def force_reload() -> RbacConfig:
    global _cache
    _cache = None
    return get()
