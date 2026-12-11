"""
工具门：把「角色策略 + 二次确认」落到每一次工具调用上

它是 LLM 循环和真实执行之间的唯一闸门。设计上刻意保持**无状态**：
每次裁决现读 rbac.yaml（热加载），现查待确认表，所以改策略不用重启。

裁决顺序（顺序本身就是策略）
────────────────────────────
1. 本地工具（whoami/usage 等）：看 local_tools，不走 MCP
2. 角色白名单不匹配 → deny（这就是 aapTools: [] 不再等于全放行的原因）
3. 单条消息工具调用次数超限 → deny（防「一条消息打穿额度」）
4. 命中 confirm_patterns → confirm（落库、冻结参数、等 yes）
5. 其余 → allow

为什么 deny 也要写审计：越权尝试本身就是信号。有人反复试
email_send_email，说明他在摸索边界，这个行为要留下痕迹。
"""

from __future__ import annotations

import json
from typing import Any, Callable

from botcore.audit import Audit
from botcore.confirm import PendingStore
from botcore.context import Decision, RequestContext
from botcore import principal_token
from botcore.rbac import RbacConfig, ToolMeta

__all__ = ["ToolGate", "LOCAL_TOOL_NAMES"]

#: 机器人自己实现的工具（不走 MCP 网关）。放在这里是为了让门能区分
#: 「该查 MCP 白名单」还是「该查 local_tools」。
LOCAL_TOOL_NAMES: frozenset[str] = frozenset({"whoami", "usage", "douyin_note"})


class ToolGate:
    def __init__(
        self,
        rbac_provider: Callable[[], RbacConfig],
        pending: PendingStore,
        audit: Audit,
        log: Callable[..., Any] = print,
        secret: str = "",
        grants_provider: Callable[[str, str], tuple[str, ...]] | None = None,
    ):
        self._rbac = rbac_provider
        self._pending = pending
        self._audit = audit
        self._log = log
        # P3：principal 域签名用。空 = 未配置 PRINCIPAL_HMAC_SECRET，
        # 此时 principal_tokens 开着的配置对非 owner 必须拒绝（fail-closed）。
        self._secret = secret
        # P1：运行时临时授权（grants.db）。门自己重算 effective 而不信任
        # 调用方带来的 ctx.policy —— 门必须是权限的唯一权威，不能被喂参。
        self._grants = grants_provider or (lambda channel, principal: ())

    # ── 裁决 ────────────────────────────────────────────────
    def decide(self, ctx: RequestContext, tool: str, args: dict[str, Any], calls_used: int) -> Decision:
        rbac = self._rbac()
        extra = self._grants(ctx.principal.channel, ctx.principal.id)
        eff = rbac.effective(ctx.role, ctx.principal.key, extra_allow=extra)
        meta = rbac.meta(tool)
        base = dict(channel=ctx.principal.channel, principal=ctx.principal.id, role=eff.role, tool=tool, args=args)

        # 0) 数据域硬边界（只有显式配置了 tools_meta 才生效，旧配置不受影响）
        if rbac.enforce_scope:
            if meta is None:
                # 没登记的新工具按 owner 域处理：owner 照常可用，其他人一律拒绝。
                # 这样网关悄悄加一个工具，不会自动暴露给外部用户。
                if eff.role != "owner":
                    self._audit.tool(**base, action="deny", reason="unknown_tool")
                    self._log(f"  ⛔ 拒绝未登记工具 {tool}（role={eff.role}）")
                    return Decision("deny", reason=f"工具「{tool}」尚未登记数据域，暂不对你开放。")
                meta = ToolMeta(scope="owner", pattern="*")
            if meta.scope == "owner" and eff.role != "owner":
                # 这条**不允许任何配置覆盖**：它保护的不是能力，是 owner 的数据。
                self._audit.tool(**base, action="deny", reason="owner_scope")
                self._log(f"  🚨 拒绝 owner 域工具 {tool}（role={eff.role}）")
                return Decision("deny", reason="该能力使用主人账号的数据，不对外授权。")
            if (rbac.principal_tokens and meta.scope == "principal" and eff.role != "owner"
                    and not self._secret):
                # 开了签名令牌但没有密钥：按人隔离无从谈起，宁可整个关掉也不回落 owner。
                self._audit.tool(**base, action="deny", reason="principal_secret_missing")
                return Decision("deny", reason="该能力需要签名配置，当前不可用。")

        # 1) 本地工具
        if tool in LOCAL_TOOL_NAMES:
            if tool in eff.local_tools:
                return Decision("allow", reason=f"local:{tool}")
            self._audit.tool(**base, action="deny", reason="本地工具未对该角色开放")
            return Decision("deny", reason="当前角色没有这个本地工具的权限。")

        # 2) 角色白名单 + 按人放行 / 拒绝
        if not rbac.allows(eff, tool):
            self._audit.tool(**base, action="deny", reason="角色白名单外")
            self._log(f"  ⛔ 拒绝 {tool}（role={eff.role} 不在白名单）")
            return Decision("deny", reason=f"当前角色（{eff.role}）无权使用该工具。")

        # 3) 单条消息调用次数
        if calls_used >= eff.max_tool_calls:
            self._audit.tool(**base, action="deny", reason="单条消息工具调用次数超限")
            return Decision("deny", reason=f"本条消息的工具调用次数已达上限（{eff.max_tool_calls}）。")

        # 4) 敏感操作 → 挂起待确认
        if rbac.is_sensitive(tool):
            if self._pending.count_for(ctx.principal.channel, ctx.principal.id) >= rbac.max_pending_per_principal:
                self._audit.tool(**base, action="deny", reason="待确认动作堆积过多")
                return Decision("deny", reason="你还有未处理的确认请求，先回 yes/no 再继续。")
            cid = self._pending.create(
                channel=ctx.principal.channel,
                chat_id=ctx.chat_id,
                principal=ctx.principal.id,
                role=eff.role,
                tool=tool,
                args=args,
            )
            self._audit.tool(**base, action="confirm", confirm_id=cid,
                             pattern=self._matched(eff, tool))
            self._log(f"  ⏸ 挂起待确认 {tool} → {cid}")
            return Decision("confirm", confirm_id=cid, reason=f"「{tool}」属于写/删/发送类操作，已挂起。")

        # 5) 放行（principal 域注入签名令牌：模型给的令牌一律先丢弃）
        self.inject(ctx, tool, args)
        return Decision("allow", reason=self._matched(eff, tool))

    def inject(self, ctx: RequestContext, tool: str, args: dict[str, Any]) -> None:
        """对 principal 域工具注入签名身份。就地改 args（llm 与 _execute 传同一个 dict）。

        没开 principal_tokens（v1 配置）或工具不在 principal 域时不做任何事。
        需要签名却签不了（无密钥）就抛错 —— decide 已挡住新增调用，这里
        防的是「挂起确认期间密钥丢了」这类边角，宁可失败也不回落 owner。
        """
        rbac = self._rbac()
        meta = rbac.meta(tool)
        if not (rbac.principal_tokens and meta and meta.scope == "principal"):
            return
        if ctx.role == "owner":
            return  # owner 调 principal 域 = 用自己的提醒，服务端按「无令牌=owner」处理
        args.pop("principal_token", None)
        if not self._secret:
            raise RuntimeError("PRINCIPAL_HMAC_SECRET 未配置，principal 域工具不可用")
        args["principal_token"] = principal_token.sign(
            ctx.principal.channel, ctx.principal.id, self._secret
        )

    @staticmethod
    def _matched(eff, tool: str) -> str:
        """命中的通配（审计用）；个人 allow 优先展示，便于回溯。"""
        import fnmatch as _fn

        lowered = tool.lower()
        for p in (*eff.allow, *eff.tools):
            if _fn.fnmatch(lowered, p.lower()):
                return p
        return ""

    # ── 执行后记一笔 ────────────────────────────────────────
    def record(self, ctx: RequestContext, tool: str, args: dict[str, Any],
               ok: bool, ms: int, result_len: int, pattern: str = "") -> None:
        self._audit.tool(
            channel=ctx.principal.channel, principal=ctx.principal.id, role=ctx.role,
            tool=tool, args=args, action="exec", ok=ok, ms=ms,
            result_len=result_len, pattern=pattern,
        )

    # ── 给用户看的确认文案 ──────────────────────────────────
    @staticmethod
    def describe(decision: Decision, tool: str, args: dict[str, Any]) -> str:
        """确认提示要让人一眼看懂「要动什么」，所以参数直接给人看（给模型看的另说）。"""
        preview = json.dumps(args or {}, ensure_ascii=False, default=str)
        if len(preview) > 220:
            preview = preview[:220] + "…"
        return (
            f"⚠️ 需要你确认（{decision.confirm_id}）\n"
            f"操作：{tool}\n"
            f"参数：{preview}\n\n"
            f"回复「yes {decision.confirm_id}」执行，回复「no」放弃。"
            f"（{decision.reason}）"
        )
