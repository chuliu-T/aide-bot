"""长任务的飞书侧进度提示（工具事件 → 少量消息，不是每条都刷）

为什么需要这一层
────────────────
ACP 模式下 DSH 一轮可以跑几分钟（实测 3m48s；25 秒的那轮里推了 7 次工具事件），
期间飞书那边原本一个字都没有。根因有两层：

1. 回调签名不匹配把工具事件吞了（见 brains/base.py 的 ``notify_tool``）
2. 就算事件在，一事件一条消息 → 一个 12 工具的邮件清理任务会刷 12 条飞书消息

所以这里做四件事：**去重**（同一个工具只算一次，反复轮询不刷屏）、**限速**
（首条要等满 first_delay 才发，3 秒内能答完的对话一条都不发；之后两条之间至少
min_interval）、**攒著说**（被限速压住的新工具名不丢，下一条播报时带出「其间还有 N 个」，
免得用户以为机器人卡在某一个工具上）、**封顶**（最多 max_lines 条）。

外加一个心跳线程：DSH 只推了一次事件然后就闷头跑的话，每 heartbeat 秒补一句
「仍在处理」，避免「像是死了」。两个默认值都是照着实测调的 —— 第一版
min_interval=10s / heartbeat=90s 时，一轮 25s 的任务里只播出了 1 条，中间仍然静默 20 秒。

⚠️ 别把这里收到的事件当审计用：DSH 推的 ``tool_call`` 通知**不完整**。同样一句
「查邮箱 + 查 Notion + 查提醒事项」，23:05 那轮推了 7 个事件，23:12 那轮只推了 1 个，
而网关日志 ``gateway/agw.out`` 证明三次工具全都真调了（每条 ``tools/call`` 都带
``mcp.target`` / ``gen_ai.tool.name`` / ``duration`` / ``mcp.session.id``）。
所以进度行只是体感提示；要审计得从网关侧按 session 关联。
"""

from __future__ import annotations

import threading
import time
from typing import Callable


def _short(name: str) -> str:
    """``mcp__gateway__email_list_messages`` → ``email_list_messages``。"""
    return name.rsplit("__", 1)[-1] if "__" in name else name


def _dur(seconds: float) -> str:
    s = int(seconds)
    return f"{s // 60}m{s % 60:02d}s" if s >= 60 else f"{s}s"


class ToolProgress:
    """把工具事件折成最多几条飞书消息；实例本身可以直接当大脑的 on_tool 回调。"""

    def __init__(
        self,
        send: Callable[[str], object],
        log: Callable[..., object] | None = None,
        *,
        first_delay: float = 3.0,
        min_interval: float = 6.0,
        max_lines: int = 4,
        heartbeat: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._sender = send
        self._log = log or (lambda *a: None)
        self._first_delay = first_delay
        self._min_interval = min_interval
        self._max_lines = max_lines
        self._heartbeat = heartbeat
        self._clock = clock
        self._t0 = clock()
        self._last_emit = 0.0
        self._emitted = 0
        self._seen: dict[str, int] = {}     # 工具名 → 次数（去重用）
        self._pending: list[str] = []       # 被限速压住、还没播出去的新工具
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.calls = 0                      # 收到的工具事件总数（含重复）

    # ── 大脑回调入口 ────────────────────────────────────────
    def __call__(self, name: str, args: dict | None = None) -> None:
        self.calls += 1
        short = _short(str(name))
        self._log(f"  → 工具 {short}")
        with self._lock:
            first_time = short not in self._seen
            self._seen[short] = self._seen.get(short, 0) + 1
            if first_time:
                self._pending.append(short)
        if not first_time:
            return                       # 反复轮询同一个工具（videonote_task）不刷屏
        self._flush()

    def _flush(self) -> None:
        now = self._clock()
        waited = now - self._t0
        with self._lock:
            if self._emitted >= self._max_lines or not self._pending:
                return
            if self._emitted == 0:
                # 第一条要等满 first_delay：3 秒内就能答完的对话不该多一条提示
                if waited < self._first_delay:
                    return
            elif now - self._last_emit < self._min_interval:
                return                    # 名字留在 _pending 里，下一条会带出来
            names = self._pending
            self._pending = []
            distinct = len(self._seen)
            self._emitted += 1
            self._last_emit = now
        label = names[-1]
        extra = len(names) - 1
        tail = (f"（已 {int(waited)}s · 第 {distinct} 个工具"
                + (f"，其间还有 {extra} 个）" if extra else "）"))
        self._emit(f"▸ {label}…{tail}")

    # ── 心跳 ────────────────────────────────────────────────
    def start(self) -> None:
        if self._heartbeat <= 0:
            return
        self._thread = threading.Thread(target=self._beat, daemon=True)
        self._thread.start()

    def _beat(self) -> None:
        while not self._stop.wait(self._heartbeat):
            waited = self._clock() - self._t0
            with self._lock:
                if self._emitted >= self._max_lines:
                    return
                tools = len(self._seen)
                self._emitted += 1
                self._last_emit = self._clock()
            self._emit(f"⏳ 仍在处理（{_dur(waited)}，已用 {tools} 个工具）…")

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
            self._thread = None

    # ── 给日志用的一句话小结 ────────────────────────────────
    def note(self) -> str:
        with self._lock:
            tools = "+".join(sorted(self._seen)) or "无"
            held = len(self._pending)
        extra = f"，另有 {held} 个未及播报" if held else ""
        return f"{self.calls} 次调用（{tools}），已播报 {self._emitted} 条{extra}"

    def _emit(self, text: str) -> None:
        """发一条进度。飞书发送失败绝不影响回答本身，但要留痕。"""
        try:
            self._sender(text)
        except Exception as exc:  # noqa: BLE001
            self._log(f"  进度消息发失败（忽略）：{type(exc).__name__}: {exc}")

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.stop()
        return False
