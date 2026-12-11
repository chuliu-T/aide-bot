"""
修飞书 SDK 长连接「40 秒必断」的问题

────────────────────────────────────────────────────────────
问题现象
────────────────────────────────────────────────────────────
日志每隔 ~40 秒就出现：

    [ERROR] receive message loop exit, err:
      sent 1011 (internal error) keepalive ping timeout;
      no close frame received

然后重连，再 40 秒又断，如此循环。

────────────────────────────────────────────────────────────
根因
────────────────────────────────────────────────────────────
`lark_oapi/ws/client.py` 里连 WebSocket 时**没有传心跳参数**：

    def _ws_connect_kwargs(connection_headers=None):
        kwargs = {}
        ...
        return kwargs        # ← 没有 ping_interval / ping_timeout

于是 `websockets` 库用了自己的默认值：
    ping_interval = 20 秒（每 20 秒发一个标准 WS ping）
    ping_timeout  = 20 秒（20 秒内没收到 pong 就判定断线，发 1011 关闭）

而**飞书服务端不回应标准 WS ping** —— 它用自己协议层的心跳
（SDK 里另有一套 `_ping_loop`，间隔由服务端下发，默认 120 秒）。

结果：客户端每 40 秒自己把连接掐掉一次。

────────────────────────────────────────────────────────────
修法
────────────────────────────────────────────────────────────
把 `websockets` 库这一层的保活关掉（`ping_interval=None`），
只保留飞书 SDK 自己那套协议层心跳。

关掉会不会更容易断？不会 —— 真正保活的是 SDK 的 `_ping_loop`，
它才是服务端认可的心跳。之前那个 20 秒 ping 反而是捣乱的。

用法：在 import lark_oapi.ws 之后、创建 Client 之前 import 本模块即可。

    import ws_patch   # noqa: F401  （副作用式打补丁）
    ws = lark.ws.Client(...)
"""

from __future__ import annotations

_patched = False


def apply() -> bool:
    """打补丁，返回是否成功（幂等，重复调用无副作用）。"""
    global _patched
    if _patched:
        return True

    try:
        import websockets
        import lark_oapi.ws.client as ws_client
    except Exception as exc:  # noqa: BLE001
        print(f"[ws_patch] 无法导入，跳过补丁：{type(exc).__name__}: {exc}", flush=True)
        return False

    # 确认 websockets.connect 支持这两个参数（不同大版本改名过）
    import inspect

    params = inspect.signature(websockets.connect).parameters
    if "ping_interval" not in params:
        print(
            f"[ws_patch] 当前 websockets 版本不支持 ping_interval 参数，跳过"
            f"（版本 {getattr(websockets, '__version__', '?')}）",
            flush=True,
        )
        return False

    original = getattr(ws_client, "_ws_connect_kwargs", None)
    if original is None:
        print("[ws_patch] 找不到 _ws_connect_kwargs，SDK 结构可能变了，跳过", flush=True)
        return False

    def patched(connection_headers=None):
        kwargs = original(connection_headers)
        # 关掉 websockets 库自身的 keepalive，交给飞书 SDK 的 _ping_loop
        kwargs["ping_interval"] = None
        kwargs["ping_timeout"] = None
        return kwargs

    ws_client._ws_connect_kwargs = patched
    _patched = True
    print(
        f"[ws_patch] 已关闭 websockets 库的保活（原默认 20s/20s），"
        f"改由飞书 SDK 协议层心跳保活（websockets {getattr(websockets, '__version__', '?')}）",
        flush=True,
    )
    return True


# import 即生效
apply()
