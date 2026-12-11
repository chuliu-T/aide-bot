"""
每个机器人自己的路径与状态（隔离的唯一来源）

为什么必须有这一层
──────────────────
最初我把 QQ 通道直接塞进了飞书机器人的进程里：同一个 config.json、同一个
.bot.pid、同一个 launchd 服务、同一份日志。那不是「两个机器人」，是
「一个机器人两个入口」——一个崩了另一个跟着挂，改飞书配置会动到 QQ，
排查时日志还混在一起。

现在两个机器人是**两个进程、两份配置、两套状态、两个服务**，共享的只有
代码（botcore 包）。它们唯一的共同点是「都调用同一个权限模型」，而权限
模型按 (channel, principal) 分键，所以身份不会串。

约定：botcore 里所有模块都**不 import 任何具体机器人项目**，
路径一律从这里取，由入口在启动时 configure() 一次。
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

__all__ = ["BotPaths", "configure", "get_paths", "DEFAULT_KB_ROOT"]


#: 默认知识库根（内容与代码分离后，内容放这里）
DEFAULT_KB_ROOT = Path.home() / "Knowledge" / "AI知识库"


@dataclass(frozen=True)
class BotPaths:
    """一个机器人实例的路径集合。

    channel 只是标签（feishu / qq），真正的隔离靠 root：两个项目各自
    一个目录，identities.db / pending.db / usage.json / logs/ 全都落在
    自己目录下，互不可见。
    """

    channel: str
    root: Path
    repo_root: Path
    env_file: str = ".env.local"

    # ── 权限层状态 ──────────────────────────────────────────
    @property
    def rbac(self) -> Path:
        return self.root / "rbac.yaml"

    @property
    def identities(self) -> Path:
        return self.root / "identities.db"

    @property
    def pending(self) -> Path:
        return self.root / "pending.db"

    @property
    def grants(self) -> Path:
        return self.root / "grants.db"

    @property
    def usage(self) -> Path:
        return self.root / "usage.json"

    @property
    def audit_dir(self) -> Path:
        return self.root / "logs"

    @property
    def env(self) -> Path:
        return self.root / self.env_file

    # ── 知识库（2026-11-12：内容与代码分离） ────────────────
    @property
    def kb_root(self) -> Path:
        """知识库「内容」根目录（笔记/daily/索引/配置都在这里）。

        环境变量 KB_ROOT 优先；否则用默认的专门库目录。
        目录不存在时返回 None（调用方优雅跳过）——开源版不捆绑外部知识库。
        """
        env = os.environ.get("KB_ROOT")
        if env:
            p = Path(env).expanduser()
            if p.exists():
                return p
        if DEFAULT_KB_ROOT.exists():
            return DEFAULT_KB_ROOT
        return None

    @property
    def kb_py(self) -> Path:
        """索引脚本（**可选外部工具**，不是本仓库的一部分）。

        开源版：环境变量 KB_PY 指向你自己的索引脚本；不设时返回 None，
        调用方（大脑工具）自行优雅跳过——绝不指错路径。
        """
        env = os.environ.get("KB_PY")
        return Path(env).expanduser() if env else None

    @property
    def daily_dir(self) -> Path:
        """每日日志目录（属于内容，跟着 KB 走）。"""
        return self.kb_root / "_系统" / "日志"

    def ensure(self) -> "BotPaths":
        self.root.mkdir(parents=True, exist_ok=True)
        self.audit_dir.mkdir(parents=True, exist_ok=True)
        return self


_current: BotPaths | None = None


def configure(paths: BotPaths) -> BotPaths:
    """在入口（app.py 启动最前面）调用一次。"""
    global _current
    _current = paths.ensure()
    return _current


def get_paths() -> BotPaths:
    if _current is None:
        raise RuntimeError(
            "botcore 未配置路径：入口必须先调用 "
            "botcore.paths.configure(BotPaths(channel=..., root=..., repo_root=...))"
        )
    return _current
