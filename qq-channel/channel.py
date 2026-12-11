"""
QQ 官方机器人的协议实现（长连接 + 被动回复）

协议来源（2026-11-06 从官方 wiki 取的，不是猜的）
────────────────────────────────────────────────
· 取 token：``POST /app/getAppAccessToken``，``expires_in`` 通常 7200 秒；
  有效期内重复获取返回同一个值，过期前 60 秒内获取才会换新的
· 取网关：``GET /gateway`` → ``{"url": "wss://api.bot.qq.com/websocket/"}``
· 握手：服务端先发 ``op=10 Hello{heartbeat_interval}``；
  客户端发 ``op=2 Identify``，``token`` 格式是 **"QQBot {AccessToken}"**（不是 Bearer），
  ``intents`` 取 ``1<<25`` = GROUP_AND_C2C_EVENT
· 心跳：``op=1``，``d`` 带最新 ``s``；重连用 ``op=6 Resume{session_id, seq}`` 补事件
· 发消息：``POST /v2/users/{user_openid}/messages`` 或
  ``POST /v2/groups/{group_openid}/messages``，被动回复要带 ``msg_id``

三个平台限制写进了代码（不是注释）
──────────────────────────────────
1. 被动回复有时效和次数：单聊 60 分钟/4 次，群聊 5 分钟/5 次 → 有回复预算
2. HTTP 200 也可能是失败 → 只看 body 的 ``err_code``
3. 内容安全码（1100101 等）是平台警告 → 打 🚨 日志，严重的会封机器人主体
"""

from __future__ import annotations

import asyncio
import json
from collections import deque
import time
from dataclasses import dataclass, field
from typing import Any, Callable

import httpx
import websockets

from botcore.config import read_env_file
from botcore.paths import get_paths
from botcore.schemas import InboundMessage

from qq_bot import attachments

__all__ = ["QQChannel"]

BASE = "https://api.bot.qq.com"
INTENTS = 1 << 25  # GROUP_AND_C2C_EVENT

#: 内容安全打击错误码（官方运营规范 §5.1）
CONTENT_BLOCK_CODES = {1100100, 1100101, 1100103, 501014, 502009, 3300006}

#: 被动回复预算：单聊 4 次/60 分钟；群聊 5 次/5 分钟
REPLY_BUDGET = {"c2c": (4, 60 * 60), "group": (5, 5 * 60)}


@dataclass
class _Budget:
    limit: int
    ttl: int
    hits: dict[str, list[float]] = field(default_factory=dict)

    def take(self, msg_id: str) -> bool:
        now = time.time()
        recent = [t for t in self.hits.get(msg_id, []) if now - t < self.ttl]
        if len(recent) >= self.limit:
            self.hits[msg_id] = recent
            return False
        recent.append(now)
        self.hits[msg_id] = recent
        if len(self.hits) > 500:
            self.hits = {k: v for k, v in self.hits.items() if v and now - v[-1] < self.ttl}
        return True


class QQChannel:
    def __init__(self, cfg: dict, pipeline, log: Callable[..., Any] = print):
        self.cfg = cfg
        self.pipeline = pipeline
        self._log = log

        env = read_env_file(get_paths().env)
        qq = cfg.get("qq") or {}
        self.appid = str(qq.get("appId") or env.get("QQBOT_APPID") or "")
        self.secret = str(qq.get("appSecret") or env.get("QQBOT_SECRET") or "")

        self._token = ""
        self._token_exp = 0.0
        # 会话与序号落盘：进程重启后还能 Resume 一次，补回停机期间的事件。
        # QQ 的 session 在被服务端判定失效前一直有效（通常几分钟到几十分钟），
        # 短暂重启（launchd kickstart、升级代码）不该让这期间的消息凭空消失。
        self._session_file = get_paths().root / ".qqbot.session"
        self._session_id, self._seq = self._load_session()
        self._budget = {k: _Budget(*v) for k, v in REPLY_BUDGET.items()}
        #: 已处理事件的 msg_id（去重）：Resume/重连会重放事件，
        #: 不挡会完整重跑一轮大脑。dict 按插入序，最旧的排最前。
        self._seen: dict[str, None] = {}
        self._client = httpx.AsyncClient(timeout=30, trust_env=False)  # 国内 API，别被系统代理带走
        #: 主事件循环。HTTP 客户端绑在它上面，所有发送都必须回到这个循环里执行。
        self._loop: asyncio.AbstractEventLoop | None = None
        #: 消息级并发上限与后台任务集合（防止慢消息阻塞接收循环）
        self._sem = asyncio.Semaphore(4)
        self._bg: set[asyncio.Task] = set()
        #: 会话队列：key → 待处理消息（同一会话串行，不同会话并行）
        self._queues: dict[str, deque] = {}
        self._workers: dict[str, asyncio.Task] = {}
        #: 单个会话最多排队几条，超了丢最老的（被动回复窗口早过了）
        self._queue_max = 5

    def configured(self) -> bool:
        return bool(self.appid and self.secret)

    # ── 会话持久化 ──────────────────────────────────────────
    def _load_session(self) -> tuple[str, int]:
        try:
            data = json.loads(self._session_file.read_text(encoding="utf-8"))
            return str(data.get("session_id") or ""), int(data.get("seq") or 0)
        except Exception:  # noqa: BLE001
            return "", 0

    def _save_session(self) -> None:
        try:
            self._session_file.write_text(
                json.dumps({"session_id": self._session_id, "seq": self._seq}),
                encoding="utf-8",
            )
        except OSError:
            pass

    # ── token ───────────────────────────────────────────────
    async def access_token(self, force: bool = False) -> str:
        now = time.time()
        if not force and self._token and now < self._token_exp - 60:
            return self._token
        resp = await self._client.post(
            f"{BASE}/app/getAppAccessToken",
            json={"appId": self.appid, "clientSecret": self.secret},
        )
        data = resp.json()
        token = data.get("access_token")
        if not token:
            raise RuntimeError(f"取 access_token 失败：{data}")
        self._token = token
        self._token_exp = now + float(data.get("expires_in") or 7200)
        self._log(f"  QQ token 已刷新（{int(self._token_exp - now)} 秒有效）")
        return token

    def _headers(self, token: str) -> dict[str, str]:
        return {"Authorization": f"QQBot {token}", "Content-Type": "application/json"}

    # ── 收 ──────────────────────────────────────────────────
    async def run(self) -> None:
        self._loop = asyncio.get_running_loop()
        while True:
            try:
                url = await self._gateway()
                # 协议层 ping/pong：半开连接（NAT 静默丢弃）20s 内探测不出来就断，
                # 交给外层重连循环。QQ 心跳只发不验，靠不了它。
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20, max_size=8 * 1024 * 1024,
                    # websockets 15 起会自动读系统代理（macOS 上配了 SOCKS），
                    # 没装 python-socks 就抛 ImportError。QQ 是国内直连，显式关掉。
                    proxy=None,
                ) as ws:
                    self._log("QQ 网关已连接")
                    hb_task = None
                    try:
                        async for raw in ws:
                            payload = json.loads(raw)
                            op = payload.get("op")
                            if payload.get("s"):
                                self._seq = payload["s"]
                                self._save_session()
                            if op == 10:
                                await self._identify(ws)
                                interval = (payload.get("d") or {}).get("heartbeat_interval", 30000) / 1000
                                hb_task = asyncio.create_task(self._heartbeat(ws, interval))
                            elif op == 0:
                                await self._dispatch(ws, payload)
                            elif op == 7:
                                self._log("QQ 要求重连")
                                break
                            elif op == 9:
                                self._log("QQ 会话失效，重新鉴权")
                                self._session_id = ""
                                await self._identify(ws)
                    finally:
                        if hb_task:
                            hb_task.cancel()
            except Exception as exc:  # noqa: BLE001
                detail = str(exc)
                self._log(f"QQ 连接异常：{type(exc).__name__}: {detail[:200]}")
                # 「接口调用超过频率限制」(100017)：重启太频繁会触发。
                # 每 3 秒撞一次只会延长限频窗口，所以指数退避。
                if "100017" in detail or "频率限制" in detail:
                    self._backoff = min(getattr(self, "_backoff", 5) * 2, 120)
                    self._log(f"  网关限频，{self._backoff} 秒后重试")
                    await asyncio.sleep(self._backoff)
                    continue
                self._backoff = 5
            await asyncio.sleep(3)

    async def _gateway(self) -> str:
        token = await self.access_token()
        resp = await self._client.get(f"{BASE}/gateway", headers=self._headers(token))
        url = resp.json().get("url")
        if not url:
            raise RuntimeError(f"取网关失败：{resp.text[:200]}")
        return url

    async def _identify(self, ws) -> None:
        token = await self.access_token()
        if self._session_id:
            payload = {"op": 6, "d": {"token": f"QQBot {token}", "session_id": self._session_id, "seq": self._seq}}
        else:
            payload = {
                "op": 2,
                "d": {
                    "token": f"QQBot {token}",
                    "intents": INTENTS,
                    "shard": [0, 1],
                    "properties": {"$os": "macos", "$browser": "qq-bot", "$device": "qq-bot"},
                },
            }
        await ws.send(json.dumps(payload))

    async def _heartbeat(self, ws, interval: float) -> None:
        while True:
            await asyncio.sleep(interval)
            try:
                await ws.send(json.dumps({"op": 1, "d": self._seq or None}))
            except Exception:  # noqa: BLE001
                return

    async def _dispatch(self, ws, payload: dict) -> None:
        event = payload.get("t") or ""
        d = payload.get("d") or {}
        if event == "READY":
            self._session_id = str(d.get("session_id") or "")
            self._save_session()
            user = d.get("user") or {}
            self._log(f"QQ 机器人已就绪：{user.get('username', '')}（session {self._session_id[:8]}）")
            return
        if event == "RESUMED":
            self._log("QQ 会话已恢复")
            return
        if event not in ("C2C_MESSAGE_CREATE", "GROUP_AT_MESSAGE_CREATE"):
            return

        msg_id = str(d.get("id") or "")
        if not msg_id:
            return
        if msg_id in self._seen:
            self._log(f"  重复事件已丢弃（msg_id={msg_id[:12]}）")
            return
        self._seen[msg_id] = None
        if len(self._seen) > 256:
            self._seen.pop(next(iter(self._seen)))

        atts = d.get("attachments") or []
        inbound = self._to_inbound(event, d)
        if inbound is None:
            if not atts:
                return
            # 纯媒体消息：下载 + 解析（OCR/转写/读文件）后再走正常流程。
            # 解析可能几秒到几分钟，放线程里，别堵接收循环。
            task = asyncio.create_task(self._handle_attachments(event, d, atts))
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
            return
        if atts:
            # 图文混发：把附件解析结果拼到文字前面，一起交给模型
            task = asyncio.create_task(self._handle_attachments(event, d, atts, base_text=inbound.text))
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
            return
        self._enqueue(inbound, event, d)

    async def _handle_attachments(self, event: str, d: dict, atts: list,
                                  base_text: str = "") -> None:
        msg_id = str(d.get("id") or "")
        try:
            items = await asyncio.to_thread(attachments.collect, atts, msg_id, self._log)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  附件处理异常：{type(exc).__name__}: {str(exc)[:160]}")
            self._send_sync(event, d, "附件处理失败了，可以重发一次或改用文字。")
            return

        body = attachments.render(items)
        text = f"{base_text}\n\n{body}".strip() if body else base_text
        if not text:
            self._send_sync(event, d, "附件收到了，但没解析出可读内容（可能是空文件或加密文件）。")
            return

        inbound = self._build_inbound(event, d, text)
        if inbound is None:
            self._send_sync(event, d, "附件收到了，但认不出是哪个会话发来的。")
            return
        self._enqueue(inbound, event, d)

    # ── 会话队列 ────────────────────────────────────────────
    def _enqueue(self, inbound, event: str, d: dict) -> None:
        """同一个人的消息排队处理，不同人的消息并行处理。

        为什么排队而不是各起一个任务：
          · brain 的历史锁是「同一会话一把」，并发跑必然有一半被回
            「上一条还在处理中」——用户看到的就是「消息被吞了」。
          · 排队后每条消息都会真正处理，顺序也符合直觉（先问先答）。
        不同会话之间仍然并行，所以不会互相拖累。
        """
        key = f"{inbound.channel}|{inbound.chat_id}|{inbound.sender_id}"
        queue = self._queues.setdefault(key, deque())
        queue.append((inbound, event, d))
        if len(queue) > self._queue_max:
            # 队列过长：丢掉最老的一条（它多半已经超出被动回复窗口），并告知
            dropped, _, dropped_d = queue.popleft()
            self._log(
                f"  ⚠️ 会话队列过长，丢弃最老一条：{dropped.text[:20]!r}"
            )
            self._send_sync("C2C_MESSAGE_CREATE" if dropped.chat_type == "p2p" else "GROUP_AT_MESSAGE_CREATE",
                            dropped_d, "你连发太多条了，我按顺序处理，前面的先回。")
        worker = self._workers.get(key)
        if worker is not None and not worker.done():
            return
        task = asyncio.create_task(self._session_worker(key))
        self._workers[key] = task
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)

    async def _session_worker(self, key: str) -> None:
        """一个会话一条流水线：取一条处理一条，直到队列空。"""
        queue = self._queues.get(key)
        if queue is None:
            return
        try:
            while queue:
                inbound, event, d = queue.popleft()
                async with self._sem:
                    try:
                        await asyncio.to_thread(
                            self.pipeline.handle,
                            inbound,
                            lambda text, _e=event, _d=d: self._send_sync(_e, _d, text),
                        )
                    except Exception as exc:  # noqa: BLE001
                        self._log(f"  QQ 处理异常：{type(exc).__name__}: {str(exc)[:160]}")
        finally:
            self._queues.pop(key, None)
            self._workers.pop(key, None)

    def _to_inbound(self, event: str, d: dict) -> InboundMessage | None:
        text = str(d.get("content") or "").strip()
        if not text:
            return None
        return self._build_inbound(event, d, text)

    def _build_inbound(self, event: str, d: dict, text: str) -> InboundMessage | None:
        """按事件类型拼 InboundMessage；文字与附件解析结果共用这一份。"""
        author = d.get("author") or {}
        if event == "C2C_MESSAGE_CREATE":
            chat_id = str(author.get("user_openid") or "")
            chat_type = "p2p"
        else:
            chat_id = str(d.get("group_openid") or "")
            chat_type = "group"
        sender = str(author.get("member_openid") or author.get("user_openid") or "")
        if not chat_id or not sender:
            return None
        return InboundMessage(
            chat_id=chat_id,
            chat_type=chat_type,
            sender_id=sender,
            message_id=str(d.get("id") or ""),
            text=text,
            content_raw=text,
            channel="qq",
        )

    # ── 发 ──────────────────────────────────────────────────
    def _send_sync(self, event: str, d: dict, text: str) -> bool:
        """在 worker 线程里被调用，但发送必须回到主事件循环。

        之前这里是 ``asyncio.run(self.send_text(...))``：每次调用新开一个循环，
        httpx 连接池里的连接却是在上一个（已关闭的）循环里建的，第二次发送就报
        ``RuntimeError: Event loop is closed``。现在统一 post 回主循环。
        """
        loop = self._loop
        if loop is None or loop.is_closed():
            self._log("  QQ 发送跳过：主事件循环不可用")
            return False
        try:
            fut = asyncio.run_coroutine_threadsafe(self.send_text(event, d, text), loop)
            return bool(fut.result(timeout=60))
        except Exception as exc:  # noqa: BLE001
            self._log(f"  QQ 发送异常：{type(exc).__name__}: {str(exc)[:200]}")
            return False

    async def send_text(self, event: str, d: dict, text: str) -> bool:
        kind = "c2c" if event == "C2C_MESSAGE_CREATE" else "group"
        msg_id = str(d.get("id") or "")
        if not self._budget[kind].take(msg_id):
            self._log(f"  QQ 回复预算用尽（{kind} → {msg_id[:12]}），不再发送")
            return False

        if kind == "c2c":
            target = str((d.get("author") or {}).get("user_openid") or "")
            url = f"{BASE}/v2/users/{target}/messages"
        else:
            target = str(d.get("group_openid") or "")
            url = f"{BASE}/v2/groups/{target}/messages"

        token = await self.access_token()
        # msg_seq 是「同一 msg_id 下的第几条回复」，单聊和群聊都必须带。
        # 之前只给群聊设了它，单聊两次发送（进度条 + 最终回答）都落到默认 0，
        # 第二次就被 QQ 判成重复消息 → err_code=40054005「消息被去重」。
        seq = len(self._budget[kind].hits.get(msg_id, [])) or 1
        body: dict[str, Any] = {
            "content": text[:4000], "msg_type": 0, "msg_id": msg_id, "msg_seq": seq,
        }

        resp = await self._client.post(url, headers=self._headers(token), json=body)
        data = resp.json() if resp.content else {}
        err = data.get("err_code") or data.get("code")

        # 被动回复窗口过期（单聊 60 分钟 / 群聊 5 分钟）：
        # 2026-11-10 线上遇到模型卡 30-47 分钟，回来时 msg_id 早已失效，
        # 用户一个字都收不到。这里改用「主动消息」兜底再发一次（有额度：
        # 20 条/分钟、1000 条/天/人），宁可多一条也要让用户看到结果。
        if err == 40034005:
            active = {k: v for k, v in body.items() if k not in ("msg_id", "msg_seq")}
            resp2 = await self._client.post(url, headers=self._headers(token), json=active)
            data2 = resp2.json() if resp2.content else {}
            err2 = data2.get("err_code") or data2.get("code")
            if not err2:
                self._log(
                    f"  ⚠️ 被动回复已过期，改用主动消息送达（len={len(text)}，{kind}）"
                )
                return True
            self._log(
                f"  QQ 主动消息也失败 err_code={err2}: {data2.get('message')} "
                f"（被动过期 40034005，active 兜底同样失败）"
            )
            return False

        if err:
            if err in CONTENT_BLOCK_CODES:
                self._log(f"  🚨 QQ 内容安全拦截（err_code={err}）：会被记进平台侧，检查输出")
            else:
                self._log(
                    f"  QQ 发送失败 err_code={err}: {data.get('message')}"
                    f"（msg_id={msg_id[:12]} msg_seq={seq} len={len(text)}）"
                    f" trace={data.get('trace_id')}"
                )
            return False
        return True

    async def close(self) -> None:
        await self._client.aclose()
