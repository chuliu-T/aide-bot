"""
审计日志：谁、什么时候、让 bot 调了哪个工具、结果如何

为什么必须单独一层
────────────────────────────────────────────────
多用户之后第一个要回答的问题是「这条数据是谁弄没的」。原来的 bot 只有
print 到 bot.log 的人类可读文本，既不能按人聚合，也没记录「谁让模型调的」。

隐私红线（本模块最要紧的设计）
────────────────────────────────────────────────
**不记录工具参数内容，只记录参数摘要。** 因为工具参数里全是隐私：
email_send_email 的正文、notion 的页面内容、videonote 的转写文本。
如果审计日志把这些原样写进去，审计文件就变成了第二个邮箱 —— 一个
谁都能 cat、还容易被误提交进 git 的第二个邮箱。

所以只存：参数键名、参数总字节数、规范化 JSON 的 sha1 前 12 位。
足够定位「是哪一次调用」，不足以还原内容。要还原内容去找被改的系统本身。
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from botcore.paths import get_paths

__all__ = ["Audit"]


def digest_args(args: dict[str, Any]) -> dict[str, Any]:
    """把参数压缩成「可定位、不可还原」的摘要。"""
    try:
        canonical = json.dumps(args, ensure_ascii=False, sort_keys=True, default=str)
    except Exception:  # noqa: BLE001
        canonical = repr(sorted((str(k), type(v).__name__) for k, v in (args or {}).items()))
    return {
        "keys": sorted(str(k) for k in (args or {})),
        "bytes": len(canonical.encode("utf-8", "replace")),
        "sha1": hashlib.sha1(canonical.encode("utf-8", "replace")).hexdigest()[:12],
    }


class Audit:
    """按天分文件的 JSONL 审计。一天一个文件，方便直接发出去或归档。"""

    def __init__(self, directory: Path | None = None):
        self.dir = directory or get_paths().audit_dir
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    # ── 写 ──────────────────────────────────────────────────
    def event(self, kind: str, **fields: Any) -> None:
        record = {"ts": round(time.time(), 3), "at": time.strftime("%Y-%m-%dT%H:%M:%S"), "kind": kind}
        for k, v in fields.items():
            if v is not None:
                record[k] = v
        line = json.dumps(record, ensure_ascii=False, default=str)
        path = self.dir / f"audit-{date.today().isoformat()}.jsonl"
        with self._lock:
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")

    # ── 常用事件（把字段名固定下来，别各处手写拼错） ─────────
    def message(self, *, channel: str, principal: str, role: str, chat_id: str,
                text_len: int, ms: int, reply_len: int | None = None, note: str = "") -> None:
        self.event("message", channel=channel, principal=principal, role=role,
                   chat_id=chat_id, text_len=text_len, ms=ms, reply_len=reply_len, note=note)

    def tool(self, *, channel: str, principal: str, role: str, tool: str, args: dict,
             action: str, ok: bool | None = None, ms: int | None = None,
             pattern: str = "", result_len: int | None = None, confirm_id: str = "",
             reason: str = "") -> None:
        self.event("tool", channel=channel, principal=principal, role=role, tool=tool,
                   action=action, ok=ok, ms=ms, pattern=pattern,
                   result_len=result_len, confirm_id=confirm_id, reason=reason,
                   **{f"arg_{k}": v for k, v in digest_args(args).items()})

    def decision(self, *, kind: str, channel: str, principal: str, **fields: Any) -> None:
        self.event(kind, channel=channel, principal=principal, **fields)

    # ── 读 ──────────────────────────────────────────────────
    def _records(self, days: int) -> list[dict]:
        out: list[dict] = []
        today = date.today()
        for delta in range(days):
            # 用 timedelta 而不是 `today.day - delta`：后者在月初会算出 0/负数，
            # 落回同一个文件，等于漏读前几天的审计。
            path = self.dir / f"audit-{(today - timedelta(days=delta)).isoformat()}.jsonl"
            if not path.exists():
                continue
            for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        out.reverse()  # 新的在前
        return out

    def tail(self, n: int = 15, kinds: tuple[str, ...] | None = None,
             principal: tuple[str, str] | None = None) -> list[dict]:
        """principal=(channel, id) 时只看这个人 —— /audit user 用，还原申请→批准→使用全链路。"""
        rows = self._records(days=3)
        if principal:
            rows = [r for r in rows
                    if r.get("channel") == principal[0] and r.get("principal") == principal[1]]
        if kinds:
            rows = [r for r in rows if r.get("kind") in kinds]
        return rows[:n]

    def usage_by_principal(self, days: int = 1) -> dict[str, dict[str, int]]:
        """按人聚合：谁调了多少工具、多少次被挡。/usage 命令用。"""
        stats: dict[str, Counter] = {}
        for r in self._records(days):
            if r.get("kind") != "tool":
                continue
            key = f"{r.get('channel')}:{r.get('principal')}"
            c = stats.setdefault(key, Counter())
            c["calls"] += 1
            if r.get("action") == "deny":
                c["denied"] += 1
            if r.get("action") == "confirm":
                c["pending"] += 1
        return {k: dict(v) for k, v in stats.items()}

    def totals(self, days: int = 1) -> dict[str, int]:
        rows = self._records(days)
        return {
            "events": len(rows),
            "messages": sum(1 for r in rows if r.get("kind") == "message"),
            "tool_calls": sum(1 for r in rows if r.get("kind") == "tool"),
            "denied": sum(1 for r in rows if r.get("kind") == "tool" and r.get("action") == "deny"),
            "pending": sum(1 for r in rows if r.get("kind") == "tool" and r.get("action") == "confirm"),
        }
