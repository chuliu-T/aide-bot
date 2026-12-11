"""
身份表：(channel, principal) → role

为什么必须有这张表（而不是继续用 config.json 的 allowedOpenIds）
──────────────────────────────────────────────────────────────
1. QQ 的 openid **只能从「用户先跟 bot 说过话」的事件里拿到**，而且按 AppID
   隔离。也就是说任何名单都没法预先填，只能「来了再登记」。
2. 原来只有一个扁平白名单，语义是「能不能说话」；多用户需要的是
   「他是什么角色」。
3. **fail-close**：查不到的人 = default_role（guest），不是「放行」也不是
   「报错」。旧逻辑 ``if allowed and sender not in allowed`` 在白名单为空时
   会短路成「所有人可用」，属于配置坏掉就往危险方向降级。

主键用 (channel, principal)：飞书 open_id 与 QQ openid 是两套命名空间，
只用 id 会串号。
"""

from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

from botcore.paths import get_paths

__all__ = ["IdentityStore"]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS identities (
    channel    TEXT NOT NULL,
    principal  TEXT NOT NULL,
    role       TEXT NOT NULL,
    nick       TEXT DEFAULT '',
    first_seen REAL NOT NULL,
    last_seen  REAL NOT NULL,
    msg_count  INTEGER DEFAULT 1,
    PRIMARY KEY (channel, principal)
);
"""


class IdentityStore:
    """SQLite 身份表。

    线程安全：飞书的事件回调是在独立线程里跑的（lark SDK 行为），
    QQ 通道将来也用自己的循环，所以这里一个连接 + 一把锁。
    """

    def __init__(self, path: Path | None = None):
        self.path = path or get_paths().identities
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(self.path), check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()

    # ── 读 ──────────────────────────────────────────────────
    def get(self, channel: str, principal: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT channel,principal,role,nick,first_seen,last_seen,msg_count"
                " FROM identities WHERE channel=? AND principal=?",
                (channel, principal),
            ).fetchone()
        if not row:
            return None
        keys = ("channel", "principal", "role", "nick", "first_seen", "last_seen", "msg_count")
        return dict(zip(keys, row))

    # ── 解析角色（首次出现自动登记） ────────────────────────
    def resolve(
        self,
        channel: str,
        principal: str,
        nick: str = "",
        *,
        default_role: str = "guest",
        owner_ids: tuple[str, ...] = (),
        bootstrap_owner_ids: tuple[str, ...] = (),
    ) -> tuple[str, bool]:
        """返回 (role, is_new)。

        - 已存在：更新 last_seen / msg_count，返回原角色
        - 不存在：命中 owner_ids 或 bootstrap_owner_ids → owner，否则 default_role
          （bootstrap_owner_ids 用来把老 config.json 里的 allowedOpenIds 平滑迁进来，
           否则你一上线就发现自己从 owner 掉成 guest）
        """
        now = time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT role FROM identities WHERE channel=? AND principal=?",
                (channel, principal),
            ).fetchone()
            if row:
                self._conn.execute(
                    "UPDATE identities SET last_seen=?, msg_count=msg_count+1,"
                    " nick=COALESCE(NULLIF(?,''), nick) WHERE channel=? AND principal=?",
                    (now, nick, channel, principal),
                )
                self._conn.commit()
                return str(row[0]), False

            role = "owner" if (principal in owner_ids or principal in bootstrap_owner_ids) else default_role
            self._conn.execute(
                "INSERT INTO identities(channel,principal,role,nick,first_seen,last_seen,msg_count)"
                " VALUES(?,?,?,?,?,?,1)",
                (channel, principal, role, nick, now, now),
            )
            self._conn.commit()
            return role, True

    # ── 写 ──────────────────────────────────────────────────
    def set_role(self, channel: str, principal: str, role: str, nick: str = "") -> bool:
        """提级/降级。人不存在时直接建行（owner 有时要先给还没说过话的人预留权限）。"""
        now = time.time()
        with self._lock:
            exists = self._conn.execute(
                "SELECT 1 FROM identities WHERE channel=? AND principal=?", (channel, principal)
            ).fetchone()
            if exists:
                self._conn.execute(
                    "UPDATE identities SET role=?, nick=COALESCE(NULLIF(?,''), nick) "
                    "WHERE channel=? AND principal=?",
                    (role, nick, channel, principal),
                )
            else:
                self._conn.execute(
                    "INSERT INTO identities(channel,principal,role,nick,first_seen,last_seen,msg_count)"
                    " VALUES(?,?,?,?,?,?,0)",
                    (channel, principal, role, nick, now, now),
                )
            self._conn.commit()
            return not exists

    def remove(self, channel: str, principal: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM identities WHERE channel=? AND principal=?", (channel, principal)
            )
            self._conn.commit()
            return cur.rowcount > 0

    # ── 查询 ────────────────────────────────────────────────
    def pending(self, limit: int = 20) -> list[dict]:
        """最近出现的 guest —— 待你决定是否提级。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT channel,principal,role,nick,first_seen,last_seen,msg_count"
                " FROM identities WHERE role='guest' ORDER BY last_seen DESC LIMIT ?",
                (limit,),
            ).fetchall()
        keys = ("channel", "principal", "role", "nick", "first_seen", "last_seen", "msg_count")
        return [dict(zip(keys, r)) for r in rows]

    def by_role(self, role: str, limit: int = 50) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT channel,principal,role,nick,first_seen,last_seen,msg_count"
                " FROM identities WHERE role=? ORDER BY last_seen DESC LIMIT ?",
                (role, limit),
            ).fetchall()
        keys = ("channel", "principal", "role", "nick", "first_seen", "last_seen", "msg_count")
        return [dict(zip(keys, r)) for r in rows]

    def counts(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute("SELECT role, COUNT(*) FROM identities GROUP BY role").fetchall()
        return {str(r[0]): int(r[1]) for r in rows}

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
