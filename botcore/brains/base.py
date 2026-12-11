"""
大脑抽象层 —— 定义「一个大脑该长什么样」，并提供工厂

设计目的
────────
以前 app.py 里到处是这种分叉：

    agent = create_brain(cfg)        # 按 brain 字段从注册表里取驱动（现在只有 acp）
    def ask_brain(...):
        if BRAIN == "acp": ...
        return asyncio.run(agent.reply(...))
    if lowered == "/reset":
        if agent is not None: agent.reset(chat_id)

每加一种大脑就要改三处，且容易漏（比如 ACP 模式的 /reset 就没实现）。
抽成 Protocol + 工厂后，**app.py 只认接口**：

    brain = create_brain(cfg)     # 只在这里决定用哪种
    brain.reply(chat_id, text)    # 调用方不再关心是哪种
    brain.reset(chat_id)

新增一种大脑（比如以后接 OpenAI Assistants / 本地 vLLM）= 新写一个类 + 工厂加一行。
"""

from __future__ import annotations

from typing import Any, Callable, Protocol, runtime_checkable

from botcore.schemas import BrainMode

#: 工具调用回调签名：on_tool(name) 或 on_tool(name, args)，两种都兼容
ToolCallback = Callable[..., Any]


def _wants_args(cb: ToolCallback) -> bool:
    """回调能不能收第二个参数（args）。按签名判，不靠试错 ——
    试错会把「回调内部的 TypeError」误当成「参数个数不对」而重试一次。"""
    import inspect

    try:
        sig = inspect.signature(cb)
    except (TypeError, ValueError):        # 内置函数等拿不到签名
        return True
    params = list(sig.parameters.values())
    if any(p.kind == p.VAR_POSITIONAL for p in params):     # *args
        return True
    positional = [p for p in params if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)]
    return len(positional) >= 2


def notify_tool(cb: ToolCallback | None, name: str, args: dict | None = None) -> None:
    """按回调能收的参数个数调用它 —— 「兼容两种签名」不能只写在注释里。

    2026-11-06 的真实事故：pipeline 传的是 ``lambda n: log(...)``（1 参），
    ACP 大脑调的是 ``on_tool(name, {})``（2 参）→ 每次工具事件都 TypeError，
    而调用点外面包着 ``except Exception: pass`` → 全线静默。表现就是
    「飞书里 3 分 48 秒一个字没有，bot.log 里连一行工具记录都没有」，
    而 DSH 其实一直在正常推 ``tool_call`` 事件。
    """
    if cb is None:
        return
    try:
        if _wants_args(cb):
            cb(name, args or {})
        else:
            cb(name)
    except Exception:  # noqa: BLE001
        # 进度提示失败不该影响回答本身（但别静默到查不到原因）
        import traceback

        traceback.print_exc()


@runtime_checkable
class Brain(Protocol):
    """所有大脑必须实现的接口。

    注意 ``reply`` 的第一个参数是 **RequestContext 而不是 chat_id**：
    多用户之后，大脑必须知道「是谁在问、他是什么角色」，才能决定给他
    看哪些工具。只传 chat_id 的话，权限只能退化成「同一会话内共享能力」，
    群里就会互相借权。
    """

    mode: BrainMode

    def reply(self, ctx: Any, text: str, on_tool: ToolCallback | None = None) -> str:
        """处理一句话，返回要发给用户的文本（同步阻塞）。"""
        ...

    def reset(self, key: str) -> None:
        """清空某个会话（key = ctx.history_key）的上下文。"""
        ...

    def close(self) -> None:
        """释放资源（子进程 / 连接）。"""
        ...


#: 大脑**驱动注册表**：模式 → 工厂。
#:
#: 为什么要注册表而不是 if/elif：大脑是可替换的驱动（现在只有 ACP；将来可能加
#: 本地模型、别的 agent 协议）。加一个新驱动只要 `register_brain(...)`，
#: 不用改这个文件、也不用改 pipeline —— 这就是「多驱动」的接入口。
_BRAIN_FACTORIES: dict[BrainMode, Callable[..., "Brain"]] = {}


def register_brain(mode: BrainMode, factory: Callable[..., "Brain"]) -> None:
    """注册（或覆盖）一个大脑驱动。

    ``factory(cfg, log=..., **deps)`` → Brain 实例。``deps`` 由调用方（pipeline）
    传进来（gate / local / rbac_provider），驱动用不到就忽略。
    """
    _BRAIN_FACTORIES[mode] = factory


def unregister_brain(mode: BrainMode) -> None:
    _BRAIN_FACTORIES.pop(mode, None)


def available_brains() -> list[str]:
    """当前注册了哪些驱动（给报错和 /help 用）。"""
    return [m.value for m in _BRAIN_FACTORIES]


def create_brain(cfg: dict, log: Callable[..., Any] = print, **deps: Any) -> "Brain":
    """按 config.json 的 ``brain`` 字段，从注册表里造一个大脑。

    2026-11-18：``llm`` 驱动已删除（代码和测试都已移除），只留 ``acp``。
    但**架构仍是多驱动**：想加新驱动就 ``register_brain(BrainMode.XXX, factory)``，
    这里不用改。见 ``botcore/brains/README`` 段的下方说明。
    """
    mode = BrainMode.from_config(cfg.get("brain"))
    factory = _BRAIN_FACTORIES.get(mode)
    if factory is None:
        raise RuntimeError(
            f"brain={mode.value!r} 没有可用的驱动（当前已注册：{available_brains() or '无'}）。\n"
            "  · 正常用法：config.json 写 \"brain\": \"acp\"\n"
            "  · 想加新驱动（例如本地模型）：在启动时调用 "
            "botcore.brains.base.register_brain(BrainMode.XXX, 你的工厂函数)\n"
            "  · brain=llm 的老实现已于 2026-11-18 删除，要找回请查 git 历史（24def11 之前）"
        )
    return factory(cfg, log=log, **deps)


def _acp_factory(cfg: dict, log: Callable[..., Any] = print, **_deps: Any) -> "Brain":
    """默认驱动：ACP（把消息交给 DSH 子进程）。"""
    from botcore.brains.acp import AcpBrain

    return AcpBrain(cfg, log=log)


#: 默认注册：ACP
register_brain(BrainMode.ACP, _acp_factory)
