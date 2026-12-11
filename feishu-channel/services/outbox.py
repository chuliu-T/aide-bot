"""
出站消息队列：回复发不出去就存起来，稍后自动重试

────────────────────────────────────────────────────────────
为什么需要
────────────────────────────────────────────────────────────
入站有补拉兜底了，但**出站没有**：

    机器人算完了 → send_text() → 网络正好断 → 失败 → 只打一行日志
                                                    ↑
                                          这条回复永久消失
                                          用户以为机器人没理他

而且从用户视角看，「没收到回复」和「消息丢了」是无法区分的。

────────────────────────────────────────────────────────────
做法
────────────────────────────────────────────────────────────
发送失败 → 落盘到 outbox.json → 后台线程每 30 秒重试一次

    ┌─────────────┐   失败    ┌──────────────┐   每 30s   ┌─────────┐
    │ send_text   │ ────────▶ │ outbox.json  │ ─────────▶ │ 重试发送 │
    └─────────────┘           └──────────────┘            └─────────┘
                                      ▲                        │
                                      └──── 成功则删除 ────────┘

重试策略：
  · 每 30 秒试一次
  · 最多 20 次（约 10 分钟）
  · 超过 1 小时仍未成功 → 放弃，写日志留证（不再无限堆积）

────────────────────────────────────────────────────────────
一个已知的理论风险
────────────────────────────────────────────────────────────
如果「其实已经发出去了，但请求超时了」，重试会导致**重复回复**。
飞书没有幂等键可用，无法彻底避免。

取舍：宁可偶尔重复一条，也不要静默丢失。重复用户能看出来，
丢失用户根本不知道 —— 前者后果轻得多。
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from pathlib import Path

MAX_AGE_SEC = 3600          # 超过 1 小时放弃
MAX_ATTEMPTS = 20           # 最多试 20 次
RETRY_INTERVAL_SEC = 30     # 重试间隔


class Outbox:
    """持久化的出站队列。线程安全，写文件用原子替换。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self.items: list[dict] = []
        self._load()

    # ── 文件 ────────────────────────────────────────────────
    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8-sig"))
            self.items = list(data.get("items") or [])
        except Exception:  # noqa: BLE001
            self.items = []

    def _save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps({"items": self.items}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self.path)      # 原子替换

    # ── 操作 ────────────────────────────────────────────────
    def add(self, chat_id: str, text: str, reply_to: str | None = None) -> str:
        """入队一条发不出去的回复，返回队列项 id。"""
        item_id = uuid.uuid4().hex[:12]
        with self._lock:
            self.items.append(
                {
                    "id": item_id,
                    "chat_id": chat_id,
                    "text": text,
                    "reply_to": reply_to,
                    "created_at": int(time.time()),
                    "attempts": 0,
                }
            )
            self._save()
        return item_id

    def snapshot(self) -> list[dict]:
        with self._lock:
            return [dict(x) for x in self.items]

    def remove(self, item_id: str) -> None:
        with self._lock:
            before = len(self.items)
            self.items = [x for x in self.items if x.get("id") != item_id]
            if len(self.items) != before:
                self._save()

    def bump_attempt(self, item_id: str) -> int:
        """记一次失败，返回累计失败次数。"""
        with self._lock:
            for x in self.items:
                if x.get("id") == item_id:
                    x["attempts"] = int(x.get("attempts", 0)) + 1
                    self._save()
                    return x["attempts"]
        return 0

    def drop_expired(self) -> list[dict]:
        """清理超时或重试过多的项，返回被丢弃的列表（供上层记日志）。"""
        now = int(time.time())
        dropped: list[dict] = []
        with self._lock:
            keep: list[dict] = []
            for x in self.items:
                age = now - int(x.get("created_at", now))
                if age > MAX_AGE_SEC or int(x.get("attempts", 0)) >= MAX_ATTEMPTS:
                    dropped.append(x)
                else:
                    keep.append(x)
            if len(keep) != len(self.items):
                self.items = keep
                self._save()
        return dropped

    def size(self) -> int:
        with self._lock:
            return len(self.items)


def run_worker(outbox: Outbox, sender, log, interval_sec: int = RETRY_INTERVAL_SEC) -> None:
    """
    后台重试线程。

    sender(item) -> bool：真正执行发送，成功返回 True。
    这个函数由调用方提供（bot.py 里传入，避免本模块依赖飞书 SDK）。
    """
    time.sleep(10)      # 启动后先等一会，避免和首批请求抢资源
    while True:
        try:
            # 先清理过期项
            for dead in outbox.drop_expired():
                log(
                    f"  放弃一条发送失败的回复（重试 {dead.get('attempts')} 次后超时）："
                    f"{str(dead.get('text'))[:40]!r}"
                )

            pending = outbox.snapshot()
            if pending:
                log(f"  出站队列还有 {len(pending)} 条待重试")
            for item in pending:
                ok = False
                try:
                    ok = bool(sender(item))
                except Exception as exc:  # noqa: BLE001
                    log(f"  重试异常：{type(exc).__name__}: {exc}")
                    ok = False
                if ok:
                    outbox.remove(item["id"])
                    log(f"  重试成功，已补发：{str(item.get('text'))[:40]!r}")
                else:
                    outbox.bump_attempt(item["id"])
        except Exception as exc:  # noqa: BLE001
            log(f"  出站队列线程出错：{type(exc).__name__}: {exc}")
        time.sleep(interval_sec)
