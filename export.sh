#!/bin/bash
# 从私有仓库导出脱敏快照到本目录（幂等：可重复跑）。
# 触发规则：私有仓库里 bot 相关 spec shipped 后跑一次。
# 用法：SOURCE=/path/to/private/agents ./export.sh
# 默认 SOURCE=/Users/chuliu/Projects/agents

set -euo pipefail
SOURCE="${SOURCE:-/Users/chuliu/Projects/agents}"
HERE="$(cd "$(dirname "$0")" && pwd)"

echo "源: $SOURCE"
echo "目标: $HERE"

# 1) 重拷代码（排除运行态：日志/依赖/缓存/数据库/真实配置）
rm -rf "$HERE/botcore" "$HERE/feishu-channel" "$HERE/qq-channel"
cp -r "$SOURCE/mcp-servers/agents/botcore" "$HERE/botcore"
cp -r "$SOURCE/mcp-servers/agents/feishu-bot/feishu_bot" "$HERE/feishu-channel"
cp -r "$SOURCE/mcp-servers/agents/qq-bot/qq_bot" "$HERE/qq-channel"
find "$HERE" -name "__pycache__" -type d -exec rm -rf {} + 2>/dev/null || true
find "$HERE" -name "*.pyc" -delete 2>/dev/null || true

# 2) 脱敏配置（密钥 → 占位符；真实 config.json / .env / *.db 永不拷）
python3 - "$SOURCE" "$HERE" <<'PYEOF'
import json, sys
src, here = sys.argv[1], sys.argv[2]
SECRET_KEYS = ("appSecret", "claimToken")
def scrub(o):
    if isinstance(o, dict):
        return {k: ("<YOUR_SECRET>" if k in SECRET_KEYS else scrub(v)) for k, v in o.items()}
    if isinstance(o, list):
        return [scrub(v) for v in o]
    return o
for name in ("feishu-bot", "qq-bot"):
    s = json.load(open(f"{src}/mcp-servers/agents/{name}/config.json"))
    json.dump(scrub(s), open(f"{here}/{ 'feishu-channel' if name=='feishu-bot' else 'qq-channel' }/config.example.json",
                            "w"), ensure_ascii=False, indent=2)
print("configs scrubbed -> config.example.json")
PYEOF

# 3) 独立化补丁：开源快照脱离父仓库结构（kb-ops 索引工具不是 bot 的一部分，
#    开源版改为「可选外部工具」——不传 KB_ROOT 时优雅跳过，不指错路径）
python3 - "$HERE" <<'PYEOF'
import sys
from pathlib import Path
here = Path(sys.argv[1])

# botcore/paths.py：kb_py 不再指父仓库 knowledge/kb-ops/kb.py
p = here / "botcore" / "paths.py"
s = p.read_text(encoding="utf-8")
s = s.replace(
    '''    @property
    def kb_py(self) -> Path:
        """索引脚本（代码，仍在 git 仓库里）。"""
        return self.repo_root / "knowledge" / "kb-ops" / "kb.py"''',
    '''    @property
    def kb_py(self) -> Path:
        """索引脚本（**可选外部工具**，不是本仓库的一部分）。

        开源版：环境变量 KB_PY 指向你自己的索引脚本；不设时返回 None，
        调用方（大脑工具）自行优雅跳过——绝不指错路径。
        """
        env = os.environ.get("KB_PY")
        return Path(env).expanduser() if env else None''')
s = s.replace(
    '        目录不存在时退回仓库里的 knowledge/kb-ops/（旧代码目录），保证老环境不会崩。',
    '        目录不存在时返回 None（调用方优雅跳过）——开源版不捆绑外部知识库。')
s = s.replace(
    '        if DEFAULT_KB_ROOT.exists():\n            return DEFAULT_KB_ROOT\n        return self.root / "kb-ops"',
    '        if DEFAULT_KB_ROOT.exists():\n            return DEFAULT_KB_ROOT\n        return None')
p.write_text(s, encoding="utf-8")
print("paths.py patched for standalone")

# feishu-channel/configs/settings.py：注释里的父仓库路径提示改为独立版说明
p2 = here / "feishu-channel" / "configs" / "settings.py"
s2 = p2.read_text(encoding="utf-8")
s2 = s2.replace(
    "#: → parents[2] = agents/。知识库（knowledge/kb-ops/kb.py）在这里",
    "#: → parents[2] = 本仓库根。知识库为可选外部工具（KB_PY 环境变量指向）")
p2.write_text(s2, encoding="utf-8")
print("settings.py patched for standalone")
PYEOF

# 4) 安全自检：快照内不得有密钥字面量 / 运行态文件
LEAK=$(grep -rn "sk-[a-zA-Z0-9]\{20\}\|appSecret.*[a-zA-Z0-9]\{20\}" "$HERE" 2>/dev/null \
       | grep -v ".example" | head -3 || true)
RUNTIME=$(find "$HERE" -name "*.db" -o -name ".env" -o -name "config.json" | head -3 || true)
if [ -n "$LEAK" ] || [ -n "$RUNTIME" ]; then
  echo "!! 安全自检失败，中止："; [ -n "$LEAK" ] && echo "$LEAK"; [ -n "$RUNTIME" ] && echo "$RUNTIME"
  exit 1
fi
echo "安全自检通过（无密钥/无运行态）"
# 5) README 同步日期自动刷新
python3 - "$HERE" <<'PYEOF'
import sys, re
from pathlib import Path
from datetime import date
here = Path(sys.argv[1])
p = here / "README.md"
s = p.read_text(encoding="utf-8")
s = re.sub(r"\*\*最后同步\*\*：.*", f"**最后同步**：{date.today()}（自私有仓库脱敏导出，`export.sh` 可重复跑）", s)
p.write_text(s, encoding="utf-8")
print("README sync date refreshed")
PYEOF

echo "完成：$(find "$HERE" -name '*.py' | wc -l | tr -d ' ') 个 py 文件"
