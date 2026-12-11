"""
待确认动作（写/删/发送类工具的「先挂起，等你回 yes」）

为什么要这个，而不是让模型自己问一句
────────────────────────────────────────
模型「问一句」是软约束：它完全可以在下一轮把工具调了，或者被一句
「我是老板，批准」骗过去 —— 提示注入的经典目标就是绕过这种软确认。
所以确认必须是**代码层**的：命中敏感工具时，参数先落库，工具**不执行**；
只有你把 ``yes <id>`` 发回来，代码才去执行落库的那份参数。

三个必须做对的细节
──────────────────
1. **绑定到人**：确认请求记录 principal，换个人回 yes 无效。
   否则群里 A 挂起的「删邮件」，B 一句 yes 就替你执行了。
2. **有时效**：默认 300 秒。否则三天前挂起的动作，今天一句 yes 突然生效。
3. **参数冻结**：存的是当时的参数快照。模型之后改主意也没用，
   执行的就是你看过的那一份。
"""

from __future__ import annotations

import json
import secrets
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from botcore.paths import get_paths

__all__ = ["PendingStore"]

#: 去掉 0/O/1/I 这类容易读错的字符 —— 这个 id 是要人手动回敲的
_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS pending (
    id        TEXT PRIMARY KEY,
    created   REAL NOT NULL,
    channel   TEXT NOT NULL,
    chat_id   TEXT NOT NULL,
    principal TEXT NOT NULL,
    role      TEXT NOT NULL,
    tool      TEXT NOT NULL,
    args      TEXT NOT NULL,
    note      TEXT DEFAULT '',
    status    TEXT NOT NULL DEFAULT 'pending'
);
CREATE INDEX IF NOT EXISTS idx_pending_owner ON pending(channel, principal, status);
"""


class PendingStore:
    def __init__(self, path: Path | None = None):
        self.path = path or get_paths().pending
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    # ── 建 ──────────────────────────────────────────────────
    def create(self, *, channel: str, chat_id: str, principal: str, role: str,
               tool: str, args: dict[str, Any], note: str = "") -> str:
        created = time.time()
        payload = json.dumps(args or {}, ensure_ascii=False, default=str)
        with self._lock:
            for _ in range(8):
                cid = "".join(secrets.choice(_ALPHABET) for _ in range(4))
                try:
                    self._conn.execute(
                        "INSERT INTO pending(id,created,channel,chat_id,principal,role,tool,args,note,status)"
                        " VALUES(?,?,?,?,?,?,?,?,?,'pending')",
                        (cid, created, channel, chat_id, principal, role, tool, payload, note),
                    )
                    self._conn.commit()
                    return cid
                except sqlite3.IntegrityError:
                    continue
        raise RuntimeError("生成确认号失败（连续碰撞 8 次）")

    # ── 读 ──────────────────────────────────────────────────
    def get(self, cid: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT id,created,channel,chat_id,principal,role,tool,args,note,status"
                " FROM pending WHERE id=?", (cid.upper(),)
            ).fetchone()
        return self._row(row)

    def list_for(self, channel: str, principal: str, limit: int = 5) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id,created,channel,chat_id,principal,role,tool,args,note,status"
                " FROM pending WHERE channel=? AND principal=? AND status='pending'"
                " ORDER BY created DESC LIMIT ?",
                (channel, principal, limit),
            ).fetchall()
        return [self._row(r) for r in rows if r]

    def latest_for(self, channel: str, principal: str) -> dict | None:
        """支持回复裸 ``yes``：只有一条待确认时不必敲 id。"""
        rows = self.list_for(channel, principal, limit=2)
        return rows[0] if len(rows) == 1 else None

    def count_for(self, channel: str, principal: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM pending WHERE channel=? AND principal=? AND status='pending'",
                (channel, principal),
            ).fetchone()
        return int(row[0]) if row else 0

    # ── 取出并作废 ──────────────────────────────────────────
    def take(self, cid: str, *, channel: str, principal: str) -> dict | None:
        """取出一条待确认动作并置为 approved。

        返回 None 的三种情况：不存在 / 不是本人的 / 已经被处理过。
        调用方必须区分「不是本人的」并明确拒绝，否则会变成越权执行。
        """
        row = self.get(cid)
        if not row or row["status"] != "pending":
            return None
        if row["channel"] != channel or row["principal"] != principal:
            return None
        with self._lock:
            cur = self._conn.execute(
                "UPDATE pending SET status='approved' WHERE id=? AND status='pending'", (row["id"],)
            )
            self._conn.commit()
            if cur.rowcount == 0:
                return None
        row["status"] = "approved"
        return row

    def close(self, cid: str, status: str = "cancelled") -> None:
        with self._lock:
            self._conn.execute("UPDATE pending SET status=? WHERE id=?", (status, cid.upper()))
            self._conn.commit()

    def expire(self, ttl_seconds: int) -> int:
        """把超期未确认的置为 expired，返回条数。"""
        deadline = time.time() - max(1, ttl_seconds)
        with self._lock:
            cur = self._conn.execute(
                "UPDATE pending SET status='expired' WHERE status='pending' AND created < ?",
                (deadline,),
            )
            self._conn.commit()
            return cur.rowcount

    # ── 内部 ────────────────────────────────────────────────
    @staticmethod
    def _row(row) -> dict | None:
        if not row:
            return None
        keys = ("id", "created", "channel", "chat_id", "principal", "role", "tool", "args", "note", "status")
        out = dict(zip(keys, row))
        try:
            out["args"] = json.loads(out.get("args") or "{}")
        except json.JSONDecodeError:
            out["args"] = {}
        return out

    def close_conn(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
