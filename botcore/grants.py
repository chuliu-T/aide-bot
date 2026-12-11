"""
临时授权 / 自助申请 / 封禁（都是**运行时状态**，所以进库不进 yaml）

为什么单独一张表，而不是继续用身份表的 role
────────────────────────────────────────────
role 回答「他是什么角色」（长期），grant 回答「他这几天被允许用什么」。
二者混在一张表里，就会出现「权限到期了，但角色也顺手被改了」这类事故。

三条必须做对的细节（与 pending.db 同一套原则）
1. **绑定到人**：grants / bans 的主键都是 (channel, principal)。
2. **过期在读取时判定**：不做定时任务，每次查询现比 expires_at，
   过期就当不存在 —— 改系统时间、重启都不影响语义。
3. **全部动作留审计**：写库只改状态，审计由 pipeline 落（谁批的、为什么）。
"""

from __future__ import annotations

import secrets
import sqlite3
import threading
import time
from pathlib import Path

from botcore.paths import get_paths

__all__ = ["AuthzStore"]

#: 与 pending.db 同一套易读字符表（去 0/O/1/I），这个码要人在 QQ 里手敲
_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS grants (
    channel    TEXT NOT NULL,
    principal TEXT NOT NULL,
    pattern   TEXT NOT NULL,
    granted_by TEXT NOT NULL,
    granted_at REAL NOT NULL,
    expires_at REAL,
    revoked_at REAL,
    note       TEXT DEFAULT '',
    PRIMARY KEY (channel, principal, pattern)
);
CREATE TABLE IF NOT EXISTS requests (
    id        TEXT PRIMARY KEY,
    channel   TEXT NOT NULL,
    principal TEXT NOT NULL,
    pattern   TEXT NOT NULL,
    reason    TEXT DEFAULT '',
    created   REAL NOT NULL,
    expires_at REAL NOT NULL,
    status    TEXT NOT NULL DEFAULT 'pending'
);
CREATE TABLE IF NOT EXISTS bans (
    channel   TEXT NOT NULL,
    principal TEXT NOT NULL,
    until     REAL,
    reason    TEXT DEFAULT '',
    created   REAL NOT NULL,
    PRIMARY KEY (channel, principal)
);
CREATE INDEX IF NOT EXISTS idx_requests_pending ON requests(status, created);
"""


class AuthzStore:
    def __init__(self, path: Path | None = None):
        self.path = path or get_paths().grants
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    # ── 临时授权 ────────────────────────────────────────────
    def grant(self, *, channel: str, principal: str, pattern: str, granted_by: str,
              ttl_seconds: float | None, note: str = "") -> None:
        """授权一个工具通配。ttl_seconds=None 表示永久（仅 owner 可批，调用方把关）。"""
        now = time.time()
        expires = now + ttl_seconds if ttl_seconds else None
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO grants"
                "(channel,principal,pattern,granted_by,granted_at,expires_at,revoked_at,note)"
                " VALUES(?,?,?,?,?,?,NULL,?)",
                (channel, principal, pattern, granted_by, now, expires, note),
            )
            self._conn.commit()

    def revoke(self, *, channel: str, principal: str, pattern: str | None = None) -> int:
        """撤销授权；pattern=None 撤销该人全部。返回受影响条数。"""
        with self._lock:
            if pattern:
                cur = self._conn.execute(
                    "UPDATE grants SET revoked_at=? WHERE channel=? AND principal=?"
                    " AND pattern=? AND revoked_at IS NULL",
                    (time.time(), channel, principal, pattern),
                )
            else:
                cur = self._conn.execute(
                    "UPDATE grants SET revoked_at=? WHERE channel=? AND principal=?"
                    " AND revoked_at IS NULL",
                    (time.time(), channel, principal),
                )
            self._conn.commit()
            return cur.rowcount

    def active_grants(self, channel: str, principal: str) -> list[dict]:
        """生效中的授权（过期 / 已撤销的当不存在）。"""
        now = time.time()
        with self._lock:
            rows = self._conn.execute(
                "SELECT pattern,granted_by,granted_at,expires_at,note FROM grants"
                " WHERE channel=? AND principal=? AND revoked_at IS NULL"
                " AND (expires_at IS NULL OR expires_at > ?)"
                " ORDER BY granted_at DESC",
                (channel, principal, now),
            ).fetchall()
        keys = ("pattern", "granted_by", "granted_at", "expires_at", "note")
        return [dict(zip(keys, r)) for r in rows]

    # ── 封禁 ────────────────────────────────────────────────
    def ban(self, *, channel: str, principal: str, days: float | None, reason: str = "") -> None:
        """days=None 表示永久。不能靠它拒绝 owner —— 由调用方把关。"""
        until = time.time() + days * 86400 if days else None
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO bans(channel,principal,until,reason,created)"
                " VALUES(?,?,?,?,?)",
                (channel, principal, until, reason, time.time()),
            )
            self._conn.commit()

    def unban(self, *, channel: str, principal: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM bans WHERE channel=? AND principal=?", (channel, principal)
            )
            self._conn.commit()
            return cur.rowcount > 0

    def is_banned(self, channel: str, principal: str) -> tuple[bool, str]:
        """返回 (是否被封, 原因)。until 过了就当没封。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT until,reason FROM bans WHERE channel=? AND principal=?",
                (channel, principal),
            ).fetchone()
        if not row:
            return False, ""
        until, reason = row
        if until is not None and float(until) <= time.time():
            return False, ""
        return True, str(reason or "")

    # ── 自助申请 ────────────────────────────────────────────
    def create_request(self, *, channel: str, principal: str, pattern: str,
                       reason: str, ttl_seconds: float) -> str:
        """创建申请，返回 4 位易读码。同一个人同一个 pattern 已有待审就直接复用（幂等）。"""
        existing = self.pending_request(channel, principal, pattern)
        if existing:
            return str(existing["id"])
        now = time.time()
        with self._lock:
            for _ in range(8):
                rid = "".join(secrets.choice(_ALPHABET) for _ in range(4))
                try:
                    self._conn.execute(
                        "INSERT INTO requests(id,channel,principal,pattern,reason,created,expires_at,status)"
                        " VALUES(?,?,?,?,?,?,?,'pending')",
                        (rid, channel, principal, pattern, reason[:200], now, now + ttl_seconds),
                    )
                    self._conn.commit()
                    return rid
                except sqlite3.IntegrityError:
                    continue
        raise RuntimeError("生成申请码失败（连续碰撞 8 次）")

    def get_request(self, rid: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT id,channel,principal,pattern,reason,created,expires_at,status"
                " FROM requests WHERE id=?", (rid.upper(),)
            ).fetchone()
        if not row:
            return None
        keys = ("id", "channel", "principal", "pattern", "reason", "created", "expires_at", "status")
        out = dict(zip(keys, row))
        # 申请本身也有有效期：过期即作废，状态当场推进（不改写库里值也能判对，
        # 但把状态推进了 /pending 才不会越积越多）
        if out["status"] == "pending" and float(out["expires_at"]) <= time.time():
            self.close_request(str(out["id"]), "expired")
            out["status"] = "expired"
        return out

    def take_request(self, rid: str, *, status: str) -> dict | None:
        """只有 pending 才能被 take；已被处理 / 已过期返回 None（幂等由调用方查 get_request）。"""
        row = self.get_request(rid)
        if not row or row["status"] != "pending":
            return None
        with self._lock:
            cur = self._conn.execute(
                "UPDATE requests SET status=? WHERE id=? AND status='pending'",
                (status, str(row["id"])),
            )
            self._conn.commit()
            if cur.rowcount == 0:
                return None
        row["status"] = status
        return row

    def close_request(self, rid: str, status: str) -> None:
        with self._lock:
            self._conn.execute("UPDATE requests SET status=? WHERE id=?", (status, rid.upper()))
            self._conn.commit()

    def pending_request(self, channel: str, principal: str, pattern: str) -> dict | None:
        now = time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT id,channel,principal,pattern,reason,created,expires_at,status"
                " FROM requests WHERE channel=? AND principal=? AND pattern=?"
                " AND status='pending' AND expires_at > ?",
                (channel, principal, pattern, now),
            ).fetchone()
        if not row:
            return None
        keys = ("id", "channel", "principal", "pattern", "reason", "created", "expires_at", "status")
        return dict(zip(keys, row))

    def count_requests_since(self, channel: str, principal: str, since: float) -> int:
        """限流用：今天（或任意起点后）提了几条申请。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM requests WHERE channel=? AND principal=?"
                " AND created >= ? AND status != 'expired'",
                (channel, principal, since),
            ).fetchone()
        return int(row[0]) if row else 0

    def count_pending_requests(self, channel: str | None = None, principal: str | None = None) -> int:
        """待审条数；给 channel+principal 时只数这个人的（限流用）。"""
        now = time.time()
        sql = ("SELECT COUNT(*) FROM requests WHERE status='pending' AND expires_at > ?")
        args: list = [now]
        if channel and principal:
            sql += " AND channel=? AND principal=?"
            args += [channel, principal]
        with self._lock:
            row = self._conn.execute(sql, args).fetchone()
        return int(row[0]) if row else 0

    def list_pending_requests(self, limit: int = 10) -> list[dict]:
        now = time.time()
        with self._lock:
            rows = self._conn.execute(
                "SELECT id,channel,principal,pattern,reason,created,expires_at,status"
                " FROM requests WHERE status='pending' AND expires_at > ?"
                " ORDER BY created DESC LIMIT ?",
                (now, limit),
            ).fetchall()
        keys = ("id", "channel", "principal", "pattern", "reason", "created", "expires_at", "status")
        return [dict(zip(keys, r)) for r in rows]

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
