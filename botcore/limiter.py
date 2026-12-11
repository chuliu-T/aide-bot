"""
用量账本：每人每小时条数、当日 token 估算、429 熔断

为什么不能只看角色
──────────────────
角色解决「能干什么」，解决不了「能喊多少次」。原来一个被 @ 的人可以
无限触发：每条消息最多 8 轮 × 70 个工具，成本是乘法。你的 .env.local 里
已经写过「MiniMax 两个 key 都已 429」—— 这不是理论风险，是发生过的事。

三个计数器
──────────
1. **每人每小时消息数**：防单人刷屏（角色里的 msgs_per_hour）。
2. **当日 token 估算**：provider 不总会回 usage，所以按字符数粗估（len/2），
   宁可高估一点，超预算就拒答并通知 owner。
3. **熔断**：一旦看到 429/额度耗尽，静默 circuit_open_seconds 秒。
   否则每个用户都会各自撞一次 429，把额度耗到彻底没得用。

状态落 usage.json（原子写），重启不清零——否则重启就是绕过限额的后门。
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import date, datetime
from pathlib import Path

from botcore.paths import get_paths

__all__ = ["UsageLedger"]


class UsageLedger:
    def __init__(self, path: Path | None = None):
        self.path = path or get_paths().usage
        self._lock = threading.Lock()
        self._state = self._load()

    # ── 状态滚动 ────────────────────────────────────────────
    @staticmethod
    def _hour_key() -> str:
        return datetime.now().strftime("%Y-%m-%dT%H")

    def _blank(self) -> dict:
        return {
            "day": date.today().isoformat(),
            "hour": self._hour_key(),
            "tokens_est": 0,
            "msg_hour": {},
            "msg_day": {},
            "tokens_user": {},               # 每人每日 token 估算（角色 tokens_per_day 用）
            "circuit": {"until": 0.0, "reason": ""},
        }

    def _roll(self) -> None:
        """跨天/跨小时清零对应计数器（在锁内调用）。"""
        st = self._state
        if st.get("day") != date.today().isoformat():
            st["day"] = date.today().isoformat()
            st["tokens_est"] = 0
            st["msg_day"] = {}
            st["tokens_user"] = {}
        if st.get("hour") != self._hour_key():
            st["hour"] = self._hour_key()
            st["msg_hour"] = {}

    def _load(self) -> dict:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("usage.json 顶层不是对象")
        except Exception:  # noqa: BLE001
            return self._blank()
        state = self._blank()
        state.update({k: raw[k] for k in state if k in raw})
        state["circuit"] = {**state["circuit"], **(raw.get("circuit") or {})}
        for key in ("msg_hour", "msg_day", "tokens_user"):
            if not isinstance(state.get(key), dict):
                state[key] = {}
        self._state = state
        self._roll()
        return state

    def _save(self) -> None:
        """原子写：先写临时文件再 replace，避免断电留下半截 JSON。"""
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self._state, ensure_ascii=False, indent=0), encoding="utf-8")
        os.replace(tmp, self.path)

    # ── 限额 ────────────────────────────────────────────────
    def allow_message(self, key: str, per_hour: int) -> tuple[bool, str]:
        with self._lock:
            self._roll()
            used = int(self._state["msg_hour"].get(key, 0))
            if per_hour > 0 and used >= per_hour:
                return False, f"本小时已发 {used} 条，上限 {per_hour} 条"
            return True, ""

    def note_message(self, key: str) -> None:
        with self._lock:
            self._roll()
            self._state["msg_hour"][key] = int(self._state["msg_hour"].get(key, 0)) + 1
            self._state["msg_day"][key] = int(self._state["msg_day"].get(key, 0)) + 1
            self._save()

    def add_tokens(self, estimated: int) -> int:
        """累加 token 估算，返回当日累计。"""
        with self._lock:
            self._roll()
            self._state["tokens_est"] = int(self._state["tokens_est"]) + max(0, int(estimated))
            self._save()
            return int(self._state["tokens_est"])

    def tokens_today(self) -> int:
        with self._lock:
            self._roll()
            return int(self._state["tokens_est"])

    def over_budget(self, max_tokens: int) -> tuple[bool, str]:
        if max_tokens <= 0:
            return False, ""
        used = self.tokens_today()
        if used >= max_tokens:
            return True, f"今日 token 估算已达 {used:,}，预算 {max_tokens:,}"
        return False, ""

    # ── 每人每日 token 估算（开放聊天的成本闸门） ─────────────
    def add_user_tokens(self, key: str, estimated: int) -> int:
        with self._lock:
            self._roll()
            used = int(self._state["tokens_user"].get(key, 0)) + max(0, int(estimated))
            self._state["tokens_user"][key] = used
            self._save()
            return used

    def user_tokens_today(self, key: str) -> int:
        with self._lock:
            self._roll()
            return int(self._state["tokens_user"].get(key, 0))

    # ── 熔断 ────────────────────────────────────────────────
    def trip(self, seconds: int, reason: str) -> float:
        until = time.time() + max(1, seconds)
        with self._lock:
            self._state["circuit"] = {"until": until, "reason": reason}
            self._save()
        return until

    def circuit(self) -> tuple[bool, int, str]:
        """返回 (是否熔断中, 剩余秒数, 原因)。"""
        with self._lock:
            circuit = self._state.get("circuit") or {}
        until = float(circuit.get("until") or 0.0)
        remaining = int(until - time.time())
        if remaining > 0:
            return True, remaining, str(circuit.get("reason") or "")
        return False, 0, ""

    def clear_circuit(self) -> None:
        with self._lock:
            self._state["circuit"] = {"until": 0.0, "reason": ""}
            self._save()

    # ── 展示 ────────────────────────────────────────────────
    def snapshot(self, key: str | None = None) -> dict:
        with self._lock:
            self._roll()
            state = json.loads(json.dumps(self._state))
        open_, remaining, reason = self.circuit()
        out = {
            "date": state["day"],
            "tokens_est": state["tokens_est"],
            "circuit": {"open": open_, "remaining_s": remaining, "reason": reason},
        }
        if key:
            out["me"] = {
                "hour": int(state["msg_hour"].get(key, 0)),
                "day": int(state["msg_day"].get(key, 0)),
            }
        return out
