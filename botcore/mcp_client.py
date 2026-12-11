"""
MCP 客户端（无 SDK 依赖）—— 直接按 JSON-RPC over HTTP 说话

    本进程 ──(Streamable HTTP / JSON-RPC)──▶ agentgateway :3000/mcp
                                              └─▶ email / notion / feishu / tasks

────────────────────────────────────────────────────────────
为什么不用官方 mcp / fastmcp 的客户端
────────────────────────────────────────────────────────────
实测 mcp==2.3.0 的 StreamableHTTP 客户端解析 agentgateway 返回的 SSE 时报
`Error parsing SSE message`，版本对不上。而这个协议本身只有四个调用：

    initialize → notifications/initialized → tools/list → tools/call

用 httpx 直接发 JSON-RPC 反而更稳、依赖更少（httpx 是 lark-oapi 的依赖，
本来就会装），也不受 SDK 版本变动影响。
"""

from __future__ import annotations

import itertools
import json
from typing import Any, Callable

import httpx

PROTOCOL_VERSION = "2025-06-18"


class McpToolbox:
    """极简 MCP 客户端：列工具、转 OpenAI function 格式、执行调用。"""

    def __init__(self, url: str, allow_tools: list[str] | None = None, timeout: float = 60.0,
                 filter_fn: Callable[[str], bool] | None = None):
        self.url = url
        self.allow = set(allow_tools or [])
        #: 角色策略是通配模式（email_list_*），不是精确名单，
        #: 所以除了 allow 集合，还支持传一个谓词来过滤工具。
        self.filter_fn = filter_fn
        self.timeout = timeout
        self._client: httpx.AsyncClient | None = None
        self._session_id: str | None = None
        self._ids = itertools.count(1)
        self._tools: list[Any] = []

    # ── 生命周期 ────────────────────────────────────────────
    async def __aenter__(self):
        self._client = httpx.AsyncClient(timeout=self.timeout)
        await self._initialize()
        return self

    async def __aexit__(self, *exc):
        if self._client is not None:
            # 必须发 DELETE 结束会话：网关每个会话都会拉起一整套 stdio target 子进程，
            # 只有会话被显式终止才回收。不发的话它们全变僵尸，攒到几十个之后
            # 网关的 initialize 直接回 500「failed to start stdio server」
            # （2026-11-17 22:28 实测：一次 initialize +7 个子进程，DELETE 后 63→56 全部回收）。
            if self._session_id:
                try:
                    await self._client.delete(self.url, headers=self._headers())
                except Exception:  # noqa: BLE001
                    pass
            await self._client.aclose()
            self._client = None

    # ── 协议底层 ────────────────────────────────────────────
    def _headers(self) -> dict[str, str]:
        h = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self._session_id:
            h["mcp-session-id"] = self._session_id
        return h

    async def _post(self, payload: dict) -> dict | None:
        """发一条 JSON-RPC。返回解析后的对象；通知类请求返回 None。"""
        assert self._client is not None, "还没连接"
        resp = await self._client.post(self.url, headers=self._headers(), json=payload)
        sid = resp.headers.get("mcp-session-id")
        if sid:
            self._session_id = sid
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:300]}")
        text = resp.text.strip()
        if not text:
            return None

        # 服务端可能回纯 JSON，也可能回 SSE（data: {...}）
        if text.startswith("{") or text.startswith("["):
            return json.loads(text)
        for line in text.splitlines():
            line = line.strip()
            if line.startswith("data:"):
                data = line[5:].strip()
                if data:
                    return json.loads(data)
        return None

    async def _request(self, method: str, params: dict | None = None) -> dict:
        payload: dict = {"jsonrpc": "2.0", "id": next(self._ids), "method": method}
        if params is not None:
            payload["params"] = params
        msg = await self._post(payload)
        if not msg:
            raise RuntimeError(f"{method} 没有返回")
        if "error" in msg:
            raise RuntimeError(f"{method} 失败: {msg['error']}")
        return msg.get("result", {})

    async def _notify(self, method: str, params: dict | None = None) -> None:
        payload: dict = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        await self._post(payload)

    async def _initialize(self) -> None:
        await self._request(
            "initialize",
            {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "feishu-bot", "version": "1.0"},
            },
        )
        await self._notify("notifications/initialized")

    # ── 工具 ────────────────────────────────────────────────
    async def load(self) -> int:
        """拉工具清单，返回可用数量。"""
        result = await self._request("tools/list")
        tools = result.get("tools", [])
        if self.allow:
            tools = [t for t in tools if t.get("name") in self.allow]
        elif self.filter_fn is not None:
            tools = [t for t in tools if self.filter_fn(str(t.get("name") or ""))]
        self._tools = tools
        return len(tools)

    @property
    def tools(self) -> list[dict]:
        return self._tools

    def as_openai_tools(self) -> list[dict]:
        out = []
        for t in self._tools:
            schema = t.get("inputSchema") or {"type": "object", "properties": {}}
            out.append(
                {
                    "type": "function",
                    "function": {
                        "name": t.get("name", ""),
                        "description": (t.get("description") or "")[:1000],
                        "parameters": _sanitize_schema(schema),
                    },
                }
            )
        return out

    async def call_raw(self, name: str, arguments: dict) -> dict:
        """执行工具，返回**未经截断**的原始 result 对象。

        为什么要有这个（2026-12-05 加）：`call()` 会把文本截在 6000 字符，
        而 reminders_list_reminders 拉全量待办有 1.3 万字符——截断后 JSON 解析直接失败。
        需要完整结果的脚本（比如每日考证打卡）走这里。
        """
        return await self._request("tools/call", {"name": name, "arguments": arguments or {}})

    async def call(self, name: str, arguments: dict) -> str:
        """执行工具，返回文本。异常也返回文本，交给模型判断。"""
        try:
            result = await self._request(
                "tools/call", {"name": name, "arguments": arguments or {}}
            )
        except Exception as exc:  # noqa: BLE001
            return f"[工具 {name} 调用失败] {type(exc).__name__}: {exc}"

        parts: list[str] = []
        for item in result.get("content", []) or []:
            if isinstance(item, dict) and item.get("type") == "text" and item.get("text"):
                parts.append(item["text"])
        if not parts:
            parts.append(json.dumps(result, ensure_ascii=False))

        text = "\n".join(parts)
        limit = 6000
        if len(text) > limit:
            return text[:limit] + f"\n…（结果过长已截断，原长 {len(text)} 字符）"
        if result.get("isError"):
            return f"[工具返回错误] {text}"
        return text


def _sanitize_schema(schema: dict) -> dict:
    """去掉 $defs/$ref 这类复杂结构，避免模型被 schema 绕晕。"""
    if not isinstance(schema, dict):
        return {"type": "object", "properties": {}}
    if "$defs" in schema or "$ref" in schema:
        props = {}
        for name, spec in (schema.get("properties") or {}).items():
            props[name] = {"type": "object", "description": "自由格式对象"} if isinstance(spec, dict) and "$ref" in spec else _strip_refs(spec)
        return {"type": "object", "properties": props, "required": schema.get("required", [])}
    return _strip_refs(schema)


def _strip_refs(node):
    if isinstance(node, dict):
        if "$ref" in node:
            return {"type": "object", "description": "自由格式对象"}
        return {k: _strip_refs(v) for k, v in node.items() if k not in ("$defs", "$schema", "additionalProperties")}
    if isinstance(node, list):
        return [_strip_refs(v) for v in node]
    return node


async def _selftest() -> None:
    import sys

    url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:3000/mcp"
    async with McpToolbox(url) as box:
        n = await box.load()
        print(f"工具数: {n}")
        for t in box.tools[:6]:
            print(" -", t.get("name"))
        r = await box.call("tasks_list_tasks", {})
        print("\ntasks_list_tasks →", r[:200])


if __name__ == "__main__":
    import asyncio

    asyncio.run(_selftest())
