"""
通用配置读取（与具体机器人无关）

原来这些函数在 feishu_bot/configs/settings.py 里，QQ 机器人要用就得
import 飞书包——那就又混在一起了。所以抽到 botcore，两个项目各取所需。
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

from botcore.paths import get_paths
from botcore.schemas import LlmConfig

__all__ = ["load_config", "read_env_file", "resolve_llm", "default_dsh_bin", "strip_comments"]


def read_env_file(path: str | Path) -> dict[str, str]:
    """解析 KEY=VALUE 形式的 .env（忽略注释和空行）。"""
    out: dict[str, str] = {}
    p = Path(path)
    if not p.exists():
        return out
    for line in p.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def strip_comments(obj):
    """剔除 `$comment*` 这类给人看的字段（config.json 里用来写说明）。"""
    if isinstance(obj, dict):
        return {k: strip_comments(v) for k, v in obj.items() if not k.startswith("$comment")}
    if isinstance(obj, list):
        return [strip_comments(v) for v in obj]
    return obj


def load_config(path: str | Path) -> dict:
    raw = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    return strip_comments(raw)


def resolve_llm(cfg: dict, env_file: str | Path | None = None) -> LlmConfig:
    """凑齐 LLM 连接信息：优先环境变量，其次 .env 文件。

    默认的 .env 路径来自当前机器人的 BotPaths（飞书用 .env.local，QQ 用 .env.qq），
    也允许 config.json 里的 llm.envFile 覆盖。
    """
    llm = cfg.get("llm") or {}
    path = env_file or llm.get("envFile") or get_paths().env
    file_env = read_env_file(path)

    def pick(*names, default=""):
        for n in names:
            if os.environ.get(n):
                return os.environ[n]
        for n in names:
            if file_env.get(n):
                return file_env[n]
        return default

    return LlmConfig(
        api_key=pick("LLM_API_KEY", "MINI_API_KEY", "OPENAI_API_KEY"),
        base_url=pick("LLM_BASE_URL", default="https://api.minimax.cn/v1"),
        model=llm.get("model") or pick("LLM_MODEL_PRIMARY", default="MiniMax-M3"),
        timeout=float(pick("LLM_TIMEOUT_SEC", default="60") or 60),
        max_rounds=int(llm.get("maxRounds") or 24),
        max_seconds=float(llm.get("maxSeconds") or 240),
    )


def default_dsh_bin() -> str:
    """ACP 模式默认 DSH 入口，跨平台解析（写死的 Windows 路径已移除）。"""
    found = shutil.which("dsh")
    if found:
        return found
    candidates = [
        Path("/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh"),
        Path("/Applications/DeepSeek Harness.app/Contents/Resources/app.asar/dsh/node_modules/.bin/dsh"),
        Path.home() / ".dsh" / "bin" / "dsh",
        Path("/usr/local/bin/dsh"),
    ]
    for c in candidates:
        if c.exists():
            return str(c)
    return ""
