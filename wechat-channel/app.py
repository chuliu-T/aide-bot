"""微信机器人：独立的进程 / 配置 / 状态（与飞书、QQ 机器人互不影响）。

通道协议：腾讯 iLink Bot API（微信官方个人号机器人接口，openilink-sdk-python 封装）。
无预共享凭据——首次启动扫码登录，bot_token 落盘复用（约 24h 过期，重扫即可）。

启动：
    python wechat-channel/app.py
"""

from __future__ import annotations

import asyncio
import signal
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
REPO_ROOT = PROJECT_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from botcore.instance import acquire, holder_pid  # noqa: E402
from botcore.paths import BotPaths, configure  # noqa: E402
from botcore.pipeline import Pipeline  # noqa: E402

try:
    from .channel import WechatChannel  # 作为包导入（export.sh 重命名为 wechat_bot 后）
except ImportError:
    sys.path.insert(0, str(PROJECT_ROOT))
    from channel import WechatChannel  # 直接运行（目录名带连字符，无法 -m 导入）  # noqa: E402

CONFIG_PATH = PROJECT_ROOT / "config.json"
PID_PATH = PROJECT_ROOT / ".wechatbot.pid"
STATE_ROOT = PROJECT_ROOT


def log(*args) -> None:
    print(f"[wechatbot {time.strftime('%H:%M:%S')}]", *args, flush=True)


def main() -> int:
    # 单实例：flock 而不是 kill -0 探活（PID 复用会把别的进程认成自己）
    if acquire(PID_PATH) is None:
        log(f"已有实例在运行（PID {holder_pid(PID_PATH) or '?'}），不重复启动")
        return 0

    if not CONFIG_PATH.exists():
        log(f"缺少 {CONFIG_PATH}")
        # 退出码 0：缺配置不该被守护进程反复拉起
        return 0

    from botcore.config import load_config

    cfg = load_config(CONFIG_PATH)

    configure(
        BotPaths(channel="wechat", root=STATE_ROOT, repo_root=REPO_ROOT, env_file=".env.wechat")
    )

    pipeline = Pipeline(cfg, log=log)
    rbac = pipeline.rbac()
    for warning in rbac.warnings:
        log(f"  ⚠️ 权限策略：{warning}")

    log("微信机器人启动")
    log(f"  大脑：{cfg.get('brain') or 'acp'}")
    log(f"  MCP：{(cfg.get('mcp') or {}).get('url')}")

    channel = WechatChannel(cfg, pipeline, log=log)

    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        asyncio.run(channel.run())
    except KeyboardInterrupt:
        log("收到 Ctrl+C，退出")
    finally:
        try:
            asyncio.run(channel.close())
        except Exception as exc:  # noqa: BLE001
            log(f"关闭时异常（忽略）：{type(exc).__name__}: {exc}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
