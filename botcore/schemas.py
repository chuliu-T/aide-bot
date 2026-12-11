"""
数据模型（全项目共用的类型定义）

为什么单独抽一层
────────────────
以前这些「结构」散在各处、以裸 dict 的形式传递：

    llm = resolve_llm(cfg)          # dict
    llm["apiKey"]                   # 字符串键，写错不报错，运行时才炸
    BRAIN = cfg.get("brain")        # 裸字符串，"LLM" / "llm" / "Acp" 大小写随意

改成 dataclass + Enum 之后：字段名写错立刻 AttributeError，
取值非法立刻 ValueError，IDE 也能补全。

约定：这一层**只放数据结构，不放逻辑**（除了最朴素的转换/校验）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class BrainMode(str, Enum):
    """大脑模式。

    - ``ACP``：把消息交给 DSH 子进程处理（不需要 LLM key）—— 唯一在用的驱动
    - ``LLM``：机器人自己调 OpenAI 兼容 API。**驱动已于 2026-11-18 删除**
      （枚举值保留：注册表用得到，也方便将来按这个模式接回一个新驱动）
    """

    LLM = "llm"
    ACP = "acp"

    @classmethod
    def from_config(cls, raw: Any, default: "BrainMode | None" = None) -> "BrainMode":
        """宽松解析：大小写/空白/None 都容忍，非法值报错而不是静默降级。"""
        fallback = default or cls.ACP
        if raw is None:
            return fallback
        text = str(raw).strip().lower()
        if not text:
            return fallback
        try:
            return cls(text)
        except ValueError:
            allowed = ", ".join(m.value for m in cls)
            raise ValueError(f"config.json 的 brain 取值非法：{raw!r}（可选：{allowed}）") from None


@dataclass(frozen=True)
class LlmConfig:
    """LLM 连接参数（由 settings.resolve_llm 组装）。"""

    api_key: str = ""
    base_url: str = "https://api.minimax.cn/v1"
    model: str = "MiniMax-M3"
    timeout: float = 60.0
    #: 单条消息最多跑几轮「想 → 调工具」。原来是 8：多步任务（抖音视频转笔记、
    #: 批量清理邮件）几乎必然撞上限，而且撞了就直接丢弃已拿到的成果。
    #: 现在 24 轮，并由 max_seconds 兜住墙钟时间，两者任一用尽都走收尾总结。
    max_rounds: int = 24
    #: 墙钟上限（秒）：轮次没跑满但时间到了，同样算预算用尽
    max_seconds: float = 240.0

    def require_key(self) -> "LlmConfig":
        """LLM 模式必须有 key，没有就尽早失败（别等第一次请求才炸）。"""
        if not self.api_key:
            raise RuntimeError(
                "找不到 LLM_API_KEY。检查 config.json 里 llm.envFile 指向的 .env 是否有该变量；"
                "或者把 brain 改成 acp，交给 DSH 处理（无需 LLM key）。"
            )
        return self


@dataclass
class InboundMessage:
    """一条入站消息（飞书推送事件或补拉结果，统一成同一种结构）。"""

    chat_id: str
    chat_type: str
    sender_id: str
    message_id: str
    text: str
    content_raw: str = ""
    create_time_ms: int | None = None
    source: str = "push"          # push（实时事件）/ catchup（轮询补拉）
    #: 通道标识：feishu / qq。权限层的身份主键是 (channel, sender_id)——
    #: 飞书 open_id 与 QQ user_openid 是两套命名空间，只用 id 会串号。
    channel: str = "feishu"
    nick: str = ""


@dataclass
class ToolEvent:
    """一次工具调用（用于日志/进度回调，不参与推理）。"""

    name: str
    arguments: dict[str, Any] = field(default_factory=dict)
