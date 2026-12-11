"""
微信 iLink 通道（个人号：扫码登录 + 长轮询收 + 被动回复发）

协议来源（2026-12-11，openilink-sdk-python 0.1.1 封装腾讯 iLink Bot API，
端点 ilinkai.weixin.qq.com）：
· 登录：get_bot_qrcode → 手机扫码确认 → bot_token（落盘复用，约 24h 过期重扫）
· 收：ilink/bot/getupdates 长轮询，游标 get_updates_buf 增量同步（断点续传）
· 发：ilink/bot/sendmessage 必须回传收到的 context_token——SDK 的 push()
  自动缓存，只能回复「给 bot 发过消息」的人，不能凭空主动推送

与 QQ 通道的差异
───────────────
· SDK 是同步阻塞的（requests）：monitor 放独立线程，主事件循环只做调度
· iLink 个人号只有私聊（chat_type 恒为 p2p），没有群
"""

from __future__ import annotations

import asyncio
import threading
from pathlib import Path
from typing import Any, Callable

from botcore.paths import get_paths
from botcore.schemas import InboundMessage

try:
    from openilink import Client, LoginCallbacks, MonitorOptions, extract_text, print_qrcode
except ImportError as exc:  # noqa: BLE001
    raise RuntimeError("缺 openilink-sdk-python：pip install openilink-sdk-python qrcode") from exc

__all__ = ["WechatChannel"]

TOKEN_FILE = "wechat_token.dat"
BUF_FILE = "sync_buf.dat"


class WechatChannel:
    def __init__(self, cfg: dict, pipeline, log: Callable[..., Any] = print):
        self.cfg = cfg
        self.pipeline = pipeline
        self._log = log
        root = get_paths().root
        self._token_file = root / TOKEN_FILE
        self._buf_file = root / BUF_FILE
        self._loop: asyncio.AbstractEventLoop | None = None
        self._client: Client | None = None

    def configured(self) -> bool:
        """微信通道无预共享凭据——首次启动扫码即可，恒为 True。"""
        return True

    # ── 登录 ─────────────────────────────────────────────────
    def _login(self) -> Client:
        token = self._token_file.read_text(encoding="utf-8").strip() \
            if self._token_file.exists() else ""
        client = Client(token=token)
        if not token:
            self._log("请用微信扫描下方二维码登录...")
            result = client.login_with_qr(callbacks=LoginCallbacks(
                on_qrcode=print_qrcode,
                on_scanned=lambda: self._log("已扫码，请在手机上确认..."),
                on_expired=lambda n, mx: self._log(f"二维码过期，刷新中 ({n}/{mx})..."),
            ))
            if not result.connected:
                raise RuntimeError(f"微信登录失败：{result.message}")
            self._token_file.write_text(result.bot_token, encoding="utf-8")
            self._log(f"登录成功! BotID={result.bot_id}")
        return client

    # ── 主循环 ───────────────────────────────────────────────
    async def run(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._client = await asyncio.to_thread(self._login)

        def handler(msg) -> None:
            text = extract_text(msg)
            if not text:
                return
            inbound = InboundMessage(
                chat_id=msg.from_user_id,
                chat_type="p2p",  # iLink 个人号只有私聊
                sender_id=msg.from_user_id,
                message_id=str(getattr(msg, "message_id", "") or ""),
                text=text,
                content_raw=text,
                channel="wechat",
            )
            asyncio.run_coroutine_threadsafe(self._process(inbound), self._loop)

        def monitor() -> None:
            # SDK 同步阻塞：独立线程跑，主循环只做调度
            self._client.monitor(handler, opts=MonitorOptions(
                initial_buf=self._buf_file.read_text(encoding="utf-8")
                if self._buf_file.exists() else "",
                on_buf_update=lambda b: self._buf_file.write_text(b, encoding="utf-8"),
                on_session_expired=lambda: self._log(
                    "会话过期（约 24h）：删除 wechat_token.dat 后重启重新扫码"),
                on_error=lambda e: self._log(f"  微信轮询错误：{str(e)[:160]}"),
            ))

        threading.Thread(target=monitor, daemon=True).start()
        self._log("微信通道已启动（Ctrl+C 退出）")
        await asyncio.Event().wait()  # 常驻

    async def _process(self, inbound: InboundMessage) -> None:
        """大脑跑在线程池（pipeline.handle 同步）；回复经 bot.push 回微信。"""

        def reply(text: str) -> bool:
            # push 依赖 SDK 缓存的 context_token：用户须先给 bot 发过消息
            self._client.push(inbound.sender_id, text)
            return True

        try:
            await asyncio.to_thread(self.pipeline.handle, inbound, reply)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  微信处理异常：{type(exc).__name__}: {str(exc)[:160]}")
            try:
                reply(f"处理出错了：{type(exc).__name__}")
            except Exception:  # noqa: BLE001
                pass  # 回复通道本身坏了，没法再告知用户

    async def close(self) -> None:
        if self._client is not None:
            self._client.stop()
