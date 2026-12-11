"""
飞书机器人的配置与路径（**只管飞书**）

和 QQ 机器人的关系
──────────────────
两者是**两个独立进程、两份配置、两套状态、两个 launchd 服务**，共享的只有
``botcore`` 这个库。所以这里不再放任何「跨机器人」的东西：

· QQ 的 AppID/AppSecret 不在这个文件里 → 在 qq-bot/.env.qq
· QQ 的身份表/待确认/审计日志不在这个目录 → 在 qq-bot/ 自己的目录下
· 「你是谁、能干什么」的判断在 botcore（同一套规则，数据各存各的）

两个「根」必须分清（移动/打包后路径才不会错位）：

    PROJECT_ROOT = 项目根（config.json、.bot.pid、start.sh 所在）
    PACKAGE_DIR  = 包目录 feishu_bot/（代码在这里）
"""

from __future__ import annotations

from pathlib import Path

# ── 路径常量 ────────────────────────────────────────────────
PACKAGE_DIR: Path = Path(__file__).resolve().parent.parent   # feishu_bot/
PROJECT_ROOT: Path = PACKAGE_DIR.parent                      # 项目根

CONFIG_PATH: Path = PROJECT_ROOT / "config.json"
PID_PATH: Path = PROJECT_ROOT / ".bot.pid"
STATE_PATH: Path = PROJECT_ROOT / "state.json"
OUTBOX_PATH: Path = PROJECT_ROOT / "outbox.json"
LOG_NAME: str = "bot.log"

#: 飞书的 LLM 密钥文件（不进 git）
ENV_PATH: Path = PROJECT_ROOT / ".env.local"

#: 仓库根：PROJECT_ROOT = agents/mcp-servers/agents/feishu-bot
#: → parents[2] = 本仓库根。知识库为可选外部工具（KB_PY 环境变量指向）
REPO_ROOT: Path = PROJECT_ROOT.parents[2]

#: 兼容旧代码：以前直接用 HERE 拼 config.json / state.json
HERE: Path = PROJECT_ROOT

# ── 通用能力从 botcore 取（避免与 QQ 机器人重复实现） ────────
from botcore.config import (  # noqa: E402
    default_dsh_bin,
    load_config as _load_config,
    read_env_file,
    resolve_llm as _resolve_llm,
    strip_comments as _strip_comments,
)


def load_config(path: Path | None = None) -> dict:
    """读 config.json，并剔除 `$comment*` 这类给人看的字段。"""
    return _load_config(path or CONFIG_PATH)


def resolve_llm(cfg: dict):
    """凑齐 LLM 连接参数（默认读本项目的 .env.local）。"""
    return _resolve_llm(cfg, env_file=ENV_PATH)


def bot_paths():
    """本机器人在 botcore 里的路径集合（状态都落在 feishu-bot/ 下）。"""
    from botcore.paths import BotPaths

    return BotPaths(
        channel="feishu",
        root=PROJECT_ROOT,
        repo_root=REPO_ROOT,
        env_file=ENV_PATH.name,
    )
