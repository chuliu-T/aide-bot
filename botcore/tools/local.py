"""
机器人自带的本地工具（不走 MCP 网关）

为什么需要本地工具
──────────────────
guest 角色被设计成「碰不到邮箱/Notion，但能给点价值」。给什么？最安全、
最可审计、又确实有用的就是**查你自己的知识库**：124 篇笔记的全文检索，
只读、无副作用、结果可引用到「路径:行号」。

知识库检索现在走 MCP 的 ``obsidian_*`` 工具（obsidian-mcp-server + Obsidian
Local REST API 插件），本地工具只保留 whoami / usage / douyin_note 这几个
「不能不经过网关」的能力。

whoami / usage 是给「这人是谁、还剩多少额度」这类自省用的，
默认只对 owner / trusted 开放。
"""

from __future__ import annotations

import json
import os
import subprocess
from typing import Any, Callable

from botcore.paths import get_paths

__all__ = ["LocalTools", "LOCAL_SPECS"]


#: OpenAI function 格式的工具定义。description 会直接进模型上下文，
#: 所以这里写的是「什么时候该用它」，不是「它是什么」。
LOCAL_SPECS: dict[str, dict[str, Any]] = {
    "whoami": {
        "type": "function",
        "function": {
            "name": "whoami",
            "description": "查询当前对话者的身份、角色和额度（用户问「我是谁/我有什么权限」时用）。",
            "parameters": {"type": "object", "properties": {}},
        },
    },
    "usage": {
        "type": "function",
        "function": {
            "name": "usage",
            "description": "查询机器人今日用量：token 估算、消息数、熔断状态（仅管理员）。",
            "parameters": {"type": "object", "properties": {}},
        },
    },
    "douyin_note": {
        "type": "function",
        "function": {
            "name": "douyin_note",
            "description": (
                "给一个抖音视频链接，自动抓取视频并提交转写/笔记任务，返回标题、作者、"
                "本地文件路径和任务 id。用户发抖音链接并要求做笔记/转写时用它。"
                "不要改用 videonote_* 抓抖音链接——那条路会被抖音风控拦。"
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "url": {
                        "type": "string",
                        "description": "抖音链接，支持 /video/<id>、v.douyin.com 短链、jingxuan?modal_id=<id>",
                    }
                },
                "required": ["url"],
            },
        },
    },
}


class LocalTools:
    def __init__(self, ledger=None, log: Callable[..., Any] = print):
        self._ledger = ledger
        self._log = log

    # ── 工具定义 ────────────────────────────────────────────
    @staticmethod
    def defs(policy) -> list[dict]:
        """只把该角色允许的本地工具交给模型 —— 模型看不到就调不了。"""
        out = []
        for name in policy.local_tools:
            spec = LOCAL_SPECS.get(name)
            if spec:
                out.append(spec)
        return out

    # ── 执行 ────────────────────────────────────────────────
    def call(self, name: str, args: dict[str, Any], ctx) -> str:
        try:
            if name == "whoami":
                return self._whoami(ctx)
            if name == "usage":
                return self._usage(ctx)
            if name == "douyin_note":
                return self._douyin_note(args)
            return f"[未知本地工具] {name}"
        except Exception as exc:  # noqa: BLE001
            self._log(f"[local] {name} 失败：{type(exc).__name__}: {exc}")
            return f"[本地工具 {name} 执行失败] {type(exc).__name__}: {exc}"

    # ── 具体实现 ────────────────────────────────────────────
    @staticmethod
    def _whoami(ctx) -> str:
        p = ctx.policy
        lines = [
            f"通道：{ctx.principal.channel}",
            f"标识：{ctx.principal.id}",
            f"角色：{ctx.role}（{getattr(p, 'description', '') or '—'}）",
            f"权限来源：{getattr(p, 'source', 'role')}",
        ]
        allow = getattr(p, "allow", ())
        deny = getattr(p, "deny", ())
        if allow:
            lines.append(f"额外放行：{', '.join(allow)}")
        if deny:
            lines.append(f"显式拒绝：{', '.join(deny)}")
        lines += [
            f"MCP 工具通配：{list(p.tools) or '（无）'}",
            f"本地工具：{list(p.local_tools) or '（无）'}",
            f"限额：{p.msgs_per_hour} 条/小时，单条最多调 {p.max_tool_calls} 次工具",
        ]
        expires = getattr(p, "expires", None)
        if expires:
            import time as _t

            left = int(expires - _t.time())
            if getattr(p, "expired", False) or left <= 0:
                lines.append("到期：已过期（按角色基线执行）")
            else:
                lines.append(f"到期：约 {left // 3600} 小时后（{left // 86400} 天）")
        return "\n".join(lines)

    def _douyin_note(self, args: dict[str, Any]) -> str:
        """抖音链接 → 本地 mp4 → 提交转写任务。

        为什么不直接调 videonote 的抖音下载器：抖音 2026-11 起要求 Argus 签名，
        非浏览器客户端一律 403（详见 catalog/douyin-403-repro.md）。
        这里走已验证的浏览器抓取脚本，再由它调用 videonote（platform=local）。
        """
        url = str(args.get("url") or "").strip()
        if "douyin.com" not in url:
            return "[douyin_note] 需要一个抖音链接。"

        root = get_paths().repo_root
        script = root / "mcp-servers/gateway/scripts/douyin_browser_fetch.py"
        py = root / "mcp-servers/gateway/tools/uv-tools/videonote/bin/python"
        if not script.exists() or not py.exists():
            return f"[douyin_note] 缺少脚本或解释器：{script} / {py}"

        env = dict(os.environ)
        env["VIDEONOTE_DATA_DIR"] = str(root / "data/videonote")
        env["VIDEONOTE_CONFIG_DIR"] = str(root / "data/videonote/config")

        try:
            proc = subprocess.run(
                [str(py), str(script), url, "--note"],
                capture_output=True, text=True, timeout=420, env=env,
            )
        except subprocess.TimeoutExpired:
            return "[douyin_note] 抓取超时（7 分钟）。抖音可能触发了验证码，稍后再试。"

        # 脚本会输出两段 JSON：视频信息 + 笔记任务；取带 path 的那段
        video: dict[str, Any] = {}
        task: dict[str, Any] = {}
        for line in (proc.stdout or "").splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if obj.get("path"):
                video = obj
            elif obj.get("task_id"):
                task = obj

        if not video:
            detail = (proc.stderr or proc.stdout or "").strip().splitlines()
            return "[douyin_note] 抓取失败：" + (detail[-1] if detail else "无输出")

        minutes = (video.get("duration_ms") or 0) / 60000
        lines = [
            f"已抓取：{(video.get('title') or '')[:60]}",
            f"作者：{video.get('author') or '未知'} · {minutes:.1f} 分钟",
            f"本地文件：{video['path']}（{video.get('bytes', 0) // 1048576} MB）",
        ]
        if task.get("task_id"):
            lines.append(f"笔记任务：{task['task_id']}（已提交，转写要几分钟）")
        return "\n".join(lines)

    def _usage(self, ctx) -> str:
        if self._ledger is None:
            return "用量账本未启用"
        snap = self._ledger.snapshot(f"{ctx.principal.channel}:{ctx.principal.id}")
        me = snap.get("me") or {}
        circuit = snap.get("circuit") or {}
        state = f"熔断中（剩 {circuit.get('remaining_s')}s，原因 {circuit.get('reason')}）" if circuit.get("open") else "正常"
        return (
            f"日期：{snap.get('date')}\n"
            f"今日 token 估算：{snap.get('tokens_est'):,}\n"
            f"我今日消息数：{me.get('day', 0)}（本小时 {me.get('hour', 0)}）\n"
            f"熔断状态：{state}"
        )
