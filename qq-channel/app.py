"""
QQ 机器人（独立进程）

和飞书机器人的关系
──────────────────
**两个机器人，不是两个入口。**

    qq-bot/          独立进程 · 独立 config.json · 独立 rbac.yaml
                     · 独立 identities.db / pending.db / usage.json / logs/
                     · 独立 launchd 服务（com.chuliu.qq-bot）
    feishu-bot/      同上（com.chuliu.feishu-bot）
    botcore/         唯一共享的东西：身份/权限/审计/大脑/流水线的**代码**

共享代码但不共享状态：身份表主键是 (channel, principal)，且两边数据库文件
都不在同一个目录，所以 QQ 的人不可能借到飞书的权限。

启动：
    python -m qq_bot
"""

from __future__ import annotations

import asyncio
import signal
import sys
import time
from pathlib import Path

_AGENTS_DIR = Path(__file__).resolve().parents[2]
if str(_AGENTS_DIR) not in sys.path:
    sys.path.insert(0, str(_AGENTS_DIR))

from botcore.instance import acquire, holder_pid  # noqa: E402
from botcore.paths import BotPaths, configure  # noqa: E402
from botcore.pipeline import Pipeline  # noqa: E402

from qq_bot.channel import QQChannel  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = PROJECT_ROOT.parents[2]
CONFIG_PATH = PROJECT_ROOT / "config.json"
PID_PATH = PROJECT_ROOT / ".qqbot.pid"
STATE_ROOT = PROJECT_ROOT


def log(*args) -> None:
    print(f"[qqbot {time.strftime('%H:%M:%S')}]", *args, flush=True)


def main() -> int:
    # 单实例：flock 而不是 kill -0 探活。PID 会被内核复用，kill -0 会把
    # 别的进程认成自己，然后 exit 0 让 launchd 不再拉起（feishu 2026-11-08
    # 停机 4h 的事故就是它）。锁由内核在进程死亡时自动释放。
    if acquire(PID_PATH) is None:
        log(f"已有实例在运行（PID {holder_pid(PID_PATH) or '?'}），不重复启动")
        return 0

    if not CONFIG_PATH.exists():
        log(f"缺少 {CONFIG_PATH}")
        # 退出码 0：KeepAlive.SuccessfulExit=false 把 0 视为「有意停止，不拉起」；
        # 只有崩溃（非零）才重启。缺配置不该被反复拉起。
        return 0

    from botcore.config import load_config

    cfg = load_config(CONFIG_PATH)

    configure(
        BotPaths(channel="qq", root=STATE_ROOT, repo_root=REPO_ROOT, env_file=".env.qq")
    )

    pipeline = Pipeline(cfg, log=log)
    rbac = pipeline.rbac()
    for warning in rbac.warnings:
        log(f"  ⚠️ 权限策略：{warning}")

    log("QQ 机器人启动")
    log(f"  权限：策略 {rbac.source} · 默认角色 {rbac.default_role} · 角色 {list(rbac.roles)}")
    log(f"  大脑：{cfg.get('brain') or 'acp'}")
    log(f"  MCP：{(cfg.get('mcp') or {}).get('url')}")

    channel = QQChannel(cfg, pipeline, log=log)
    if not channel.configured():
        log("✗ 缺少 QQ 凭据：在 .env.qq 里写 QQBOT_APPID / QQBOT_SECRET")
        log("  创建机器人：https://q.qq.com/qqbot/openclaw/login.html")
        return 0

    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        asyncio.run(channel.run())
    except KeyboardInterrupt:
        log("收到 Ctrl+C，退出")
    finally:
        try:
            asyncio.run(channel.close())
        except Exception as exc:  # noqa: BLE001
            # httpx 连接绑在已关闭的循环上，close 在新循环里可能失败；
            # 关闭失败不该改变退出码（SIGTERM 后 0=留在停止状态）
            log(f"关闭时异常（忽略）：{type(exc).__name__}: {exc}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
