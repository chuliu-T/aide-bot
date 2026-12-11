"""
文本处理工具

`clean_reply` 原来埋在 brains/llm.py 里（该文件 2026-11-18 已删除），但它是**两条大脑共用**的出口清洗逻辑
（ACP 模式同样会把 DSH 的思考片段带出来），所以提到 utils 层供双方复用。
"""

from __future__ import annotations

import re

#: 完整闭合的思考块：<think …>…</think>
_THINK_RE = re.compile(r"<think\b[^>]*>.*?</think\s*>", re.S | re.I)

#: 只开不闭（被 max_tokens 截断）：从 <think 一路丢到结尾
_THINK_UNCLOSED_RE = re.compile(r"<think\b[^>]*>.*\Z", re.S | re.I)

#: 残留的孤立标签
_THINK_TAG_RE = re.compile(r"</?think\b[^>]*>", re.I)


def clean_reply(text: str) -> str:
    """去掉 <think> 思考块和残留标签，返回可直接发出去的文本。

    MiniMax-M3 / DeepSeek 这类带推理的模型会把思考过程包在 <think>…</think> 里返回。
    飞书是聊天窗口，不能把思考过程原样发出去（既难看又费 token），
    而且历史里如果留着 tag，下一轮还会继续累积。
    """
    if not text:
        return ""
    out = _THINK_RE.sub("", text)
    out = _THINK_UNCLOSED_RE.sub("", out)
    out = _THINK_TAG_RE.sub("", out)
    return out.strip()


def first_line(text: str, limit: int = 120) -> str:
    """取第一行并截断——用于日志里展示工具参数等长文本。"""
    line = (text or "").strip().splitlines()[0] if (text or "").strip() else ""
    return line if len(line) <= limit else line[:limit] + "…"
