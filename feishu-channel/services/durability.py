"""
消息不丢失：持久化去重 + 断线补拉

────────────────────────────────────────────────────────────
为什么光靠「长连接推送」不够
────────────────────────────────────────────────────────────
长连接是「服务端推给我」：

    你在飞书发消息 → 飞书服务端 →（WebSocket）→ 我们的进程

推送链路有几个天然的漏洞：

  1. 连接断开的瞬间，飞书推不进来 → 这条消息可能就丢了
  2. 进程刚好在重启 → 同理
  3. 飞书重试几次仍失败 → 放弃

而且我们**无法确认**「刚才有没有消息没收到」。

────────────────────────────────────────────────────────────
解决思路：推送 + 主动补拉（at-least-once）
────────────────────────────────────────────────────────────
两条路同时走：

    ① 推送（实时）      ：收到就处理，延迟低
    ② 定时补拉（兜底）  ：每 60 秒问飞书「这个会话最近有没有新消息」

    两边都按 message_id 去重，所以同一条消息处理两遍也只会执行一次。

补拉用飞书官方 API：
    client.im.v1.message.list(
        container_id_type="chat", container_id=<chat_id>,
        start_time=<上次处理到的毫秒时间戳 - 60秒>)

只要 API 能查到，消息就不会丢 —— 因为消息本来就在飞书的服务器上，
推送只是「通知我们有新消息」，真正的事实来源是服务器。

────────────────────────────────────────────────────────────
持久化
────────────────────────────────────────────────────────────
去重记录和「每个会话处理到哪」存在 state.json：

    {
      "processed": ["om_xxx", "om_yyy", ...],        ← 处理过的消息 id
      "last_seen": { "oc_abc": 1792892565883, ... }  ← 每个会话的时间水位线
    }

进程重启后接着用，不会重复回复，也不会漏。
"""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

MAX_PROCESSED = 2000          # 最多记住 2000 条消息 id，防止文件无限长
LOOKBACK_MS = 60_000          # 补拉时往前多看 60 秒，容忍时钟误差
MAX_ATTEMPTS = 3              # 一条消息最多重试 3 次（坏消息别无限重试）


class DurableInbox:
    """持久化的「收件箱状态」：去过重 + 补拉水位线。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self.processed: list[str] = []
        self._processed_set: set[str] = set()
        self.last_seen: dict[str, int] = {}
        #: 处理中（只在内存里）：进程活着的时候用来挡重复投递
        self._inflight: dict[str, int] = {}
        #: 未完成的消息：chat_id → {msg_id: create_time_ms}。
        #: 落盘是为了「进程崩了也能重做」；它同时把水位线**拉住**，
        #: 免得后来的消息把失败的那条越过去（越过去 = 永久丢）
        self._pending: dict[str, dict[str, int]] = {}
        #: 每条消息已经尝试过几次（落盘），超过 MAX_ATTEMPTS 就放弃
        self._attempts: dict[str, int] = {}
        self._load()

    # ── 读写文件 ────────────────────────────────────────────
    def _load(self) -> None:
        if not self.path.exists():
            return
        try:
            data = json.loads(self.path.read_text(encoding="utf-8-sig"))
        except Exception:  # noqa: BLE001
            return
        self.processed = list(data.get("processed") or [])[-MAX_PROCESSED:]
        self._processed_set = set(self.processed)
        self.last_seen = {str(k): int(v) for k, v in (data.get("last_seen") or {}).items()}
        self._pending = {
            str(chat): {str(m): int(t) for m, t in (items or {}).items()}
            for chat, items in (data.get("pending") or {}).items()
        }
        self._attempts = {str(k): int(v) for k, v in (data.get("attempts") or {}).items()}

    def _save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        payload = {
            "processed": self.processed[-MAX_PROCESSED:],
            "last_seen": self.last_seen,
            "pending": self._pending,
            "attempts": self._attempts,
        }
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        tmp.replace(self.path)      # 原子替换，避免写一半断电把文件搞坏

    # ── 去重（三态）────────────────────────────────────────
    # 2026-11-13 修：原来只有「processed」一个集合，而且收到消息就立刻记进去。
    # 于是「收到」=「处理完了」—— 处理中崩溃/超时的消息会被补拉当成已处理跳过，
    # 水位线也已经推过去了 → 消息永久丢失。堵久了就变成丢，这是「消息堵塞」最坏的一档。
    #
    # 现在三态：
    #   inflight  处理中（内存态）：挡住 push/catchup 的重复投递
    #   processed 已完成：不再处理
    #   pending   未完成（失败/崩溃残留）：下一轮补拉会**重做**
    # 并且 since() 会被 pending 拉住水位线 —— 不让后面的消息把失败的那条越过去。
    def is_processed(self, msg_id: str) -> bool:
        """已完成或正在处理，都算「别再重复处理」。"""
        with self._lock:
            return msg_id in self._processed_set or msg_id in self._inflight

    def begin(self, msg_id: str, chat_id: str | None = None,
              create_time_ms: int | None = None) -> bool:
        """登记「开始处理」。

        返回 False = 这条已完成 / 正在处理 / 重试次数用尽，调用方应跳过。
        """
        with self._lock:
            if msg_id in self._processed_set or msg_id in self._inflight:
                return False
            if self._attempts.get(msg_id, 0) >= MAX_ATTEMPTS:
                # 试太多次了：认赔，标记为已处理，别再拖住水位线
                self._remember(msg_id)
                self._drop_pending(msg_id)
                self._save()
                return False
            self._inflight[msg_id] = int(time.time() * 1000)
            if chat_id and create_time_ms:
                self._pending.setdefault(chat_id, {})[msg_id] = int(create_time_ms)
            self._attempts[msg_id] = self._attempts.get(msg_id, 0) + 1
            if len(self._attempts) > MAX_PROCESSED:      # 别让坏消息把状态文件撑爆
                for old_id in list(self._attempts)[: len(self._attempts) - MAX_PROCESSED]:
                    self._attempts.pop(old_id, None)
            self._save()
            return True

    def finish(self, msg_id: str, chat_id: str | None = None,
               create_time_ms: int | None = None) -> None:
        """处理完成：进 processed、撤掉 pending，水位线可以往前推了。"""
        with self._lock:
            self._inflight.pop(msg_id, None)
            self._drop_pending(msg_id)
            self._remember(msg_id)
            self._attempts.pop(msg_id, None)
            if chat_id and create_time_ms:
                prev = self.last_seen.get(chat_id, 0)
                if create_time_ms > prev:
                    self.last_seen[chat_id] = create_time_ms
            self._save()

    def fail(self, msg_id: str) -> None:
        """处理失败：撤掉 inflight（不重跑这一轮），但**留在 pending 里**。

        留在 pending 的两个作用：
          ① 水位线被它拉住 → 下一轮补拉不会跳过它 → 会重做
          ② 记录重试次数 → 超过 MAX_ATTEMPTS 才真正放弃

        取舍与出站队列一致：宁可重复一次，也不要静默丢掉一条用户消息。
        """
        with self._lock:
            self._inflight.pop(msg_id, None)
            self._save()

    def give_up(self, msg_id: str) -> None:
        """重试次数用尽：标记为已处理并放开水位线（记一笔，别再拖住补拉）。"""
        with self._lock:
            self._inflight.pop(msg_id, None)
            self._drop_pending(msg_id)
            self._remember(msg_id)
            self._attempts.pop(msg_id, None)
            self._save()

    # ── 内部小工具 ──────────────────────────────────────────
    def _remember(self, msg_id: str) -> None:
        if msg_id in self._processed_set:
            return
        self.processed.append(msg_id)
        self._processed_set.add(msg_id)
        if len(self.processed) > MAX_PROCESSED:
            drop = len(self.processed) - MAX_PROCESSED
            for old in self.processed[:drop]:
                self._processed_set.discard(old)
            self.processed = self.processed[drop:]

    def _drop_pending(self, msg_id: str) -> None:
        for chat, items in list(self._pending.items()):
            if msg_id in items:
                items.pop(msg_id, None)
                if not items:
                    self._pending.pop(chat, None)

    def mark(self, msg_id: str, chat_id: str | None = None, create_time_ms: int | None = None) -> None:
        """兼容旧调用：一次性标记为已处理。

        ⚠️ 新代码请用 begin/finish/fail —— 「收到就记为已处理」会丢消息（见上面）。
        """
        with self._lock:
            self._inflight.pop(msg_id, None)
            self._drop_pending(msg_id)
            self._remember(msg_id)
            self._attempts.pop(msg_id, None)
            if chat_id and create_time_ms:
                prev = self.last_seen.get(chat_id, 0)
                if create_time_ms > prev:
                    self.last_seen[chat_id] = create_time_ms
            self._save()

    # ── 水位线 ──────────────────────────────────────────────
    def chats(self) -> list[str]:
        with self._lock:
            return list(self.last_seen.keys())

    def add_chat(self, chat_id: str, seed_lookback_ms: int = 3_600_000) -> None:
        """登记一个会话。新会话的水位线设为「一小时前」，避免一上来就拉太多历史。"""
        with self._lock:
            if chat_id not in self.last_seen:
                self.last_seen[chat_id] = int(time.time() * 1000) - seed_lookback_ms
                self._save()

    def since(self, chat_id: str) -> int:
        """这个会话要从哪个时间点开始补拉。

        水位线 = min(已处理到的位置, 该会话最早那条未完成消息的时间) - 回看窗口。
        用 min 是为了**不让后来的消息把失败的那条越过去** —— 越过去就是永久丢。
        """
        with self._lock:
            mark = self.last_seen.get(chat_id, 0)
            pending = self._pending.get(chat_id) or {}
            if pending:
                mark = min([mark] + list(pending.values()))
            return max(0, mark - LOOKBACK_MS)


def fetch_recent(client, chat_id: str, start_time_ms: int, page_size: int = 20,
                 strict: bool = False) -> list[dict]:
    """
    用飞书 API 拉某个会话在某时间点之后的消息。

    返回原始 message 对象列表。出错时：strict=True → 抛出（让补拉循环知道
    「这轮没拉到」并退避重试）；strict=False（默认）→ 返回空列表（旧行为）。
    原来无论成功失败都返回 []，补拉循环分不清「没有新消息」和「网络断了」，
    于是网络一抖，消息就一直堵在飞书那边直到下一轮 —— 而下一轮也可能继续失败。
    """
    try:
        from lark_oapi.api.im.v1 import ListMessageRequest
    except Exception:  # noqa: BLE001
        return []

    try:
        # ⚠️ 飞书这个接口的 start_time / end_time 单位是「秒」，不是毫秒
        #    （实测：传毫秒会静默返回 0 条，不报错，很难发现）
        start_s = int(start_time_ms) // 1000
        end_s = int(time.time())
        req = (
            ListMessageRequest.builder()
            .container_id_type("chat")
            .container_id(chat_id)
            .start_time(str(start_s))
            .end_time(str(end_s))          # 不传会被判定 start>end 报 230001
            .sort_type("ByCreateTimeAsc")
            .page_size(page_size)
            .build()
        )
        resp = client.im.v1.message.list(req)
        if not resp.success():
            if strict:
                raise RuntimeError(f"飞书返回 {resp.code} {resp.msg}")
            print(f"[catchup] 拉取 {chat_id} 失败: {resp.code} {resp.msg}", flush=True)
            return []
        data = resp.data
        items = getattr(data, "items", None) or []
        return list(items)
    except Exception as exc:  # noqa: BLE001
        if strict:
            raise
        print(f"[catchup] 拉取 {chat_id} 异常: {type(exc).__name__}: {exc}", flush=True)
        return []


def extract_plain(object_or_dict, *path, default=None):
    """兼容 SDK 对象和 dict 两种取值方式（不同版本返回类型不一样）。"""
    cur = object_or_dict
    for key in path:
        if cur is None:
            return default
        if isinstance(cur, dict):
            cur = cur.get(key)
        else:
            cur = getattr(cur, key, None)
    return default if cur is None else cur
