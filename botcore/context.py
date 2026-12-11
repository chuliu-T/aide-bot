"""
权限层的数据结构（只放结构，不放逻辑）

为什么要单独一层
────────────────
大脑（brains/）、通道（channels/）、流水线（core/pipeline.py）都要知道
「这条消息是谁发的、他是什么角色、他的额度还剩多少」。以前这些信息
只存在于 app.py 的局部变量里，通道一多（飞书 + QQ）就会各处自己拼一份，
拼法不一致 → 权限判断出现分叉。这里把它们固定成一个对象往下传。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

#: 通道标识
CHANNEL_FEISHU = "feishu"
CHANNEL_QQ = "qq"


@dataclass(frozen=True)
class Principal:
    """一个「人」。

    必须带 channel：飞书的 open_id 和 QQ 的 user_openid 是两套命名空间，
    而且 QQ 的 openid **按 AppID 隔离**（同一个人在不同 bot 下 openid 不同），
    所以 (channel, id) 才是主键，单独用 id 会串号。
    """

    channel: str
    id: str
    nick: str = ""

    @property
    def key(self) -> str:
        return f"{self.channel}:{self.id}"


@dataclass
class RequestContext:
    """一条入站消息的完整上下文，往下传给大脑和工具门。"""

    principal: Principal
    role: str
    policy: Any                       # rbac.RolePolicy（避免循环 import，用 Any）
    chat_id: str
    chat_type: str = "p2p"            # p2p / group
    message_id: str = ""
    #: 会话历史的 key。**故意按人分桶，不按会话分桶**：
    #: 以前 LLM 历史是 chat_id 一份，群里两个人共用上下文，
    #: A 的私密内容会被 B 看到，B 的话还会影响 A 的回复。
    history_key: str = ""

    def __post_init__(self) -> None:
        if not self.history_key:
            self.history_key = f"{self.principal.channel}|{self.chat_id}|{self.principal.id}"

    @property
    def is_group(self) -> bool:
        return self.chat_type == "group"


@dataclass
class Decision:
    """工具门对一次工具调用的裁决。"""

    action: str                       # allow / deny / confirm
    reason: str = ""
    confirm_id: str = ""
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def allowed(self) -> bool:
        return self.action == "allow"

    def as_tool_result(self) -> str:
        """把裁决翻译成「给模型看的工具返回值」。

        拒绝/待确认都必须让模型明白发生了什么，否则它会以为调用成功，
        然后向用户谎报「已经发了/已经删了」。
        """
        if self.action == "deny":
            return f"[权限不足，未执行] {self.reason} 请告诉用户当前角色无权进行该操作。"
        if self.action == "confirm":
            return (
                f"[已挂起，等待用户确认 {self.confirm_id}] {self.reason} "
                f"请告知用户：回复「yes {self.confirm_id}」执行，回复「no」放弃。"
                f"在用户确认之前，不要声称该操作已完成。"
            )
        return ""
