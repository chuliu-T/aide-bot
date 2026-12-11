"""
ACP 客户端（线程版）—— 把「发一句话」变成 DSH agent 的一次运行

────────────────────────────────────────────────────────────
C 方案到底是什么
────────────────────────────────────────────────────────────
不调用 LLM API，而是让 **DSH 自己**去跑：

    飞书消息 ──▶ 本模块 ──(JSON-RPC over stdin/stdout)──▶ dsh --profile acp
                                                              │
                                                              ├─ 用 acp.models 里第一个可用的通道（不是固定某个）
                                                              ├─ 用 agentgateway 的 65 个工具
                                                              └─ 带会话、带审批

好处：
  · 不需要新的 LLM key（DSH 里已经配好了）
  · 模型/参数只在一处改（DSH 配置）
  · 工具、审批、会话持久化全部直接复用

────────────────────────────────────────────────────────────
一次对话的报文（ndjson：一行一个 JSON）
────────────────────────────────────────────────────────────

  ① 我们→它  initialize
     {"jsonrpc":"2.0","id":1,"method":"initialize",
      "params":{"protocolVersion":1,"clientCapabilities":{"fs":{"readTextFile":false,"writeTextFile":false}}}}
  ② 它→我们  {"jsonrpc":"2.0","id":1,"result":{"agentInfo":{"name":"deepseek-harness-acp"},...}}

  ③ 我们→它  session/new（顺便挂 MCP 工具）
     {"jsonrpc":"2.0","id":2,"method":"session/new",
      "params":{"cwd":"E:/code/agents",
                "mcpServers":[{"type":"http","name":"gateway",
                               "url":"http://127.0.0.1:3000/mcp","headers":[]}]}}
  ④ 它→我们  {"jsonrpc":"2.0","id":2,"result":{"sessionId":"..."}}

  ⑤ 我们→它  session/prompt
     {"jsonrpc":"2.0","id":3,"method":"session/prompt",
      "params":{"sessionId":"...","prompt":[{"type":"text","text":"我邮箱有什么新邮件"}]}}

  ⑥ 它→我们  边跑边推（通知，无 id）
     {"jsonrpc":"2.0","method":"session/update",
      "params":{"sessionId":"...","update":{"sessionUpdate":"agent_message_chunk",
                "content":{"type":"text","text":"正在查…"}}}}
     sessionUpdate 可能的取值：
       agent_message_chunk（回复正文，要拼起来）
       agent_thought_chunk（思考过程，一般丢弃）
       tool_call / tool_call_update（工具调用状态）
       config_option_update / usage_update

  ⑦ 它→我们  {"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn"}}  ← 这轮结束

  反向请求（它→我们，必须先回，否则 prompt 一直等）：
     {"jsonrpc":"2.0","id":99,"method":"session/request_permission","params":{...}}
     回：{"jsonrpc":"2.0","id":99,"result":{"outcome":{"outcome":"selected","optionId":"allow"}}}
"""

from __future__ import annotations

import itertools
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path

from botcore.brains.base import notify_tool
from botcore.config import default_dsh_bin, load_config
from botcore.paths import get_paths
from botcore.schemas import BrainMode


#: 出现这些特征 = 「这个模型/通道自己有问题」，该换下一个候选，而不是把错误甩给用户。
#: 2026-11-18 实测过的几种：no api key（通道没 key）、unknown model（模型名不存在）、
#: 429 / quota / insufficient balance（额度或限流）、401 unauthorized。
MODEL_FAIL_HINTS = (
    "no api key", "unknown model", "model not found", "invalid model", "not supported",
    "unauthorized", "401", "429", "quota", "insufficient", "rate limit", "ratelimit",
    "too many requests", "exceeded",
    # DSH 在通道不通/额度耗尽时会先报 "turn failed: Request timed out"（它自己的
    # HTTP 超时），而不是 429。2026-11-18 实测：minimax 额度用完就是这个形状，
    # 不认它的话要白等 60 秒重建子进程才轮到换模型。
    "timed out", "timeout",
)


def looks_like_model_failure(exc: BaseException) -> bool:
    """这个异常是不是「模型/通道的问题」（→ 换下一个候选）。"""
    text = str(exc).lower()
    return any(h in text for h in MODEL_FAIL_HINTS)


class AcpAborted(RuntimeError):
    """用户 /stop 放弃了正在等待的这一轮。

    带着**已经收到的部分正文**抛出 —— 都跑了 3 分钟、字都流回来一半了，
    丢掉比留给用户更糟。
    """

    def __init__(self, partial: str = ""):
        super().__init__("本轮已被 /stop 放弃")
        self.partial = partial


class AcpSession:
    """一个常驻的 DSH agent 子进程，可反复提问。"""

    def __init__(
        self,
        cwd: str,
        mcp_servers: list[dict] | None = None,
        dsh_bin: str | None = None,
        profile: str = "acp",
        permission_default: str = "allow",
        verbose: bool = False,
    ):
        self.cwd = cwd
        self.mcp_servers = mcp_servers or []
        #: 解析顺序：显式传入 → 环境变量 DSH_BIN → 跨平台探测（PATH / 桌面版 CLI 启动器）
        self.dsh_bin = dsh_bin or os.environ.get("DSH_BIN") or default_dsh_bin()
        self.profile = profile
        self.permission_default = permission_default
        self.verbose = verbose

        self._proc: subprocess.Popen | None = None
        self._ids = itertools.count(1)
        self._pending: dict[int, dict] = {}
        self._lock = threading.Lock()          # 写 stdin 加锁
        self._pending_lock = threading.Lock()
        self._reader: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._closed = False
        #: stderr 尾部（40 行）：握手/请求失败时把真实原因带出来，
        #: 否则用户只看到「超时」，而 DSH 打不开 profile 的报错全在 stderr
        self._stderr_tail: deque[str] = deque(maxlen=40)
        # 当前 prompt 的流式收集器
        self._collector: dict | None = None
        #: 最近一次 session/new 返回的 configOptions（模型、思考强度候选）
        self.config_options: list[dict] = []

    # ── 启动命令行 ──────────────────────────────────────────
    def _argv(self) -> list[str]:
        """DSH 入口有两种形态，不能用一句 `node <bin>` 打发。

        · ``*.js``：npm/npx 装的 CLI，直接交给 node
        · 桌面版启动器（无扩展名的 sh 脚本）：它内部用
          ``ELECTRON_RUN_AS_NODE`` 跑 asar 里的 ``cli.js``。asar 路径只有
          Electron 的 fs 能解析，硬塞给 node 只会得到一句
          ``Cannot find module '...app.asar/...'``，看不出跟 node 有关。
        """
        entry = self.dsh_bin
        flags = ["--profile", self.profile]
        if entry.endswith((".js", ".mjs", ".cjs")):
            return ["node", entry, *flags]
        return [entry, *flags]

    # ── 启停 ────────────────────────────────────────────────
    def start(self, timeout: float = 120.0) -> None:
        if not self.dsh_bin:
            raise RuntimeError(
                "没找到 DSH CLI，ACP 大脑起不来。三种修法任选其一："
                "① 装桌面版或 `npm i -g @deepseek-ai/dsh`；"
                "② 把 config.json 的 acp.dshBin 指到 dsh 可执行文件（macOS 桌面版在 "
                "/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh）；"
                "③ 给机器人进程设 DSH_BIN 环境变量。"
            )
        argv = self._argv()
        entry = argv[0]
        if not Path(entry).exists() and not shutil.which(entry):
            raise RuntimeError(f"DSH 入口不存在：{entry}（改 config.json 的 acp.dshBin）")

        env = dict(os.environ)
        env.setdefault("PYTHONIOENCODING", "utf-8")
        if self.verbose:
            print(f"[acp] 启动子进程：{argv} (cwd={self.cwd})", flush=True)
        self._proc = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=self.cwd,
            env=env,
        )
        self._reader = threading.Thread(target=self._read_loop, daemon=True)
        self._reader.start()
        self._stderr_thread = threading.Thread(target=self._stderr_loop, daemon=True)
        self._stderr_thread.start()

        try:
            res = self._request(
                "initialize",
                {
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "fs": {"readTextFile": False, "writeTextFile": False},
                        "terminal": False,
                    },
                },
                timeout=timeout,
            )
        except TimeoutError as exc:
            # 摊开「子进程是否还活着 + stderr 尾部」：DSH profile 起不来的真实
            # 原因只在 stderr 里，光等一个 timeout 只会得到一句没用的超时
            dead_code = self._proc.poll()
            state = "子进程仍在运行" if dead_code is None else f"子进程已退出 code={dead_code}"
            self.close()
            raise RuntimeError(
                f"ACP 握手超时（{timeout:.0f}s，入口 {argv[0]}，profile={self.profile}，{state}）"
                f"{self._tail_text()}"
            ) from exc
        info = (res or {}).get("agentInfo", {})
        if self.verbose:
            print(f"[acp] 已连接 {info.get('name')} {info.get('version')}", flush=True)

    def close(self) -> None:
        self._closed = True
        if self._proc:
            try:
                if self._proc.stdin:
                    self._proc.stdin.close()
            except Exception:  # noqa: BLE001
                pass
            try:
                self._proc.terminate()
                self._proc.wait(timeout=5)
            except Exception:  # noqa: BLE001
                try:
                    self._proc.kill()
                except Exception:  # noqa: BLE001
                    pass
            self._proc = None

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.close()

    # ── 底层读写 ────────────────────────────────────────────
    def _send(self, obj: dict) -> None:
        if not self._proc or not self._proc.stdin:
            raise RuntimeError("ACP 进程未启动")
        line = (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")
        with self._lock:
            self._proc.stdin.write(line)
            self._proc.stdin.flush()
        if self.verbose:
            print(f"[acp→] {line.decode('utf-8').strip()[:220]}", flush=True)

    def _read_loop(self) -> None:
        assert self._proc and self._proc.stdout
        while not self._closed:
            raw = self._proc.stdout.readline()
            if not raw:
                break
            text = raw.decode("utf-8", errors="replace").strip()
            if not text:
                continue
            if self.verbose:
                print(f"[acp←] {text[:220]}", flush=True)
            try:
                msg = json.loads(text)
            except json.JSONDecodeError:
                continue
            try:
                self._dispatch(msg)
            except Exception as exc:  # noqa: BLE001
                print(f"[acp] 处理消息出错: {type(exc).__name__}: {exc}", flush=True)

    def _stderr_loop(self) -> None:
        assert self._proc and self._proc.stderr
        while not self._closed:
            raw = self._proc.stderr.readline()
            if not raw:
                break
            s = raw.decode("utf-8", errors="replace").rstrip()
            if not s:
                continue
            self._stderr_tail.append(s)      # 不管 verbose 都留着，供失败时引用
            if self.verbose:
                print(f"[acp:err] {s[:240]}", flush=True)

    def _dispatch(self, msg: dict) -> None:
        # 1) 响应
        if "id" in msg and "method" not in msg:
            with self._pending_lock:
                slot = self._pending.pop(msg["id"], None)
            if slot:
                slot["result"] = msg.get("result")
                slot["error"] = msg.get("error")
                slot["event"].set()
            return

        # 2) agent → 我们的请求（必须先回）
        if "id" in msg and "method" in msg:
            self._answer_request(msg)
            return

        # 3) 通知。DSH 这版只推 session/update（实测一轮 6 条全在这上面），
        #    但协议里还有 session/event，帧长得一样 —— 两种都认，别靠猜
        if msg.get("method") in ("session/update", "session/event"):
            params = msg.get("params") or {}
            upd = params.get("update") or params
            col = self._collector
            if not col:
                return
            kind = upd.get("sessionUpdate")
            if kind == "agent_message_chunk":
                c = upd.get("content") or {}
                if c.get("type") == "text" and c.get("text"):
                    col["chunks"].append(c["text"])
                    cb = col.get("on_chunk")
                    if cb:
                        try:
                            cb(c["text"])
                        except Exception:  # noqa: BLE001
                            pass
            elif kind == "tool_call":
                # 工具名在 title 里（形如 mcp__gateway__email_list_messages）
                name = upd.get("title") or upd.get("toolCallId") or "tool"
                col.setdefault("tools", []).append(name)
                notify_tool(col.get("on_tool"), name, upd.get("rawInput") or {})
            elif kind == "tool_call_update":
                status = str(upd.get("status") or "")
                if status:
                    col.setdefault("tool_status", {})[str(upd.get("toolCallId") or "")] = status

    def _pick_option(self, options: list[dict]) -> str | None:
        """在 request_permission 的候选项里挑一个。

        ``permissionDefault`` 是按 id 精确匹配的（config 里写的 "allow"），但
        DSH 各版本给的 id 不一定是这个字面（见过 allow_once / allow_always）。
        精确 id 命中不了就退回按 kind 判断，别让一次审批卡住整条对话。
        """
        if not options:
            return None
        want = (self.permission_default or "allow").strip().lower()
        reject = want in ("reject", "deny", "no")
        for opt in options:
            if str(opt.get("optionId", "")).lower() == want:
                return opt.get("optionId")
        for opt in options:
            kind = str(opt.get("kind", "")).lower()
            if reject and kind.startswith("reject"):
                return opt.get("optionId")
            if not reject and kind.startswith("allow"):
                return opt.get("optionId")
        for opt in options:
            if not reject and "allow" in str(opt.get("optionId", "")).lower():
                return opt.get("optionId")
        return options[0].get("optionId")

    def _answer_request(self, msg: dict) -> None:
        method = msg.get("method", "")
        if method == "session/request_permission":
            options = (msg.get("params") or {}).get("options") or []
            option_id = self._pick_option(options)
            self._send(
                {
                    "jsonrpc": "2.0",
                    "id": msg["id"],
                    "result": {"outcome": {"outcome": "selected", "optionId": option_id}},
                }
            )
            if self.verbose:
                title = ((msg.get("params") or {}).get("toolCall") or {}).get("title", "")
                print(f"[acp] 权限询问 {title!r} → 自动选 {option_id}", flush=True)
            return

        # 其他请求一律回「不支持」
        self._send(
            {
                "jsonrpc": "2.0",
                "id": msg["id"],
                "error": {"code": -32601, "message": f"unsupported: {method}"},
            }
        )

    def _request(self, method: str, params: dict, timeout: float = 300.0,
                 abort: threading.Event | None = None, partial: list[str] | None = None):
        rid = next(self._ids)
        slot = {"event": threading.Event(), "result": None, "error": None}
        with self._pending_lock:
            self._pending[rid] = slot
        self._send({"jsonrpc": "2.0", "id": rid, "method": method, "params": params})

        # 分片等：DSH 子进程要是中途挂了，读线程只会安静 EOF，
        # 一直 wait(timeout) 就等于让飞书那边干等 600 秒没反馈
        deadline = time.monotonic() + timeout
        while not slot["event"].wait(0.5):
            if abort is not None and abort.is_set():
                # 迟到的响应会因为 rid 已被摘掉而被忽略（_dispatch 里 pop 不到就丢），
                # 不会串到下一轮的 collector 上
                with self._pending_lock:
                    self._pending.pop(rid, None)
                raise AcpAborted("".join(partial or []))
            code = self._proc.poll() if self._proc is not None else None
            if code is not None:
                with self._pending_lock:
                    self._pending.pop(rid, None)
                raise RuntimeError(f"DSH 子进程在 {method} 期间退出（code={code}）{self._tail_text()}")
            if time.monotonic() >= deadline:
                with self._pending_lock:
                    self._pending.pop(rid, None)
                raise TimeoutError(f"{method} 超时（{timeout:.0f}s）{self._tail_text()}")

        if slot["error"]:
            raise RuntimeError(f"{method} 失败: {slot['error']}{self._tail_text()}")
        return slot["result"]

    def _tail_text(self, n: int = 6) -> str:
        """把 stderr 尾部拼进错误信息；没有就返回空串。"""
        tail = "\n".join(list(self._stderr_tail)[-n:]).strip()
        return f"\nstderr 尾部：\n{tail[:600]}" if tail else ""

    # ── 业务 ────────────────────────────────────────────────
    def new_session(self, cwd: str | None = None) -> str:
        res = self._request(
            "session/new",
            {"cwd": cwd or self.cwd, "mcpServers": self.mcp_servers},
        )
        sid = (res or {}).get("sessionId")
        if not sid:
            raise RuntimeError(f"session/new 没给 sessionId: {res}")
        #: 顺手留下本会话的可选配置（模型 / reasoning_effort），供上层挑模型
        self.config_options = (res or {}).get("configOptions") or []
        return sid

    # ── 会话配置（模型等）────────────────────────────────────
    def model_options(self, config_id: str = "model") -> list[str]:
        """把 configOptions 里 model 的候选 value 拍平成一层列表。"""
        out: list[str] = []
        for opt in self.config_options or []:
            if opt.get("id") != config_id:
                continue
            for item in opt.get("options") or []:
                if item.get("value"):
                    out.append(item["value"])
                for sub in item.get("options") or []:      # 按 provider 分了组
                    if sub.get("value"):
                        out.append(sub["value"])
        return out

    def set_config(self, session_id: str, config_id: str, value: str) -> bool:
        """``session/set_config_option``：换模型 / 思考强度，失败返回 False（不抛）。

        两个坑（实测踩过）：

        · 参数名是 ``configId``，不是 ``id``；方法名带下划线，不是 camelCase
        · ``value`` 必须是 DSH 给的**原样字符串**，形如
          ``["deepseek-account","deepseek-flash"]``（逗号后无空格）。
          拿 ``json.dumps`` 默认分隔符重排一下就变成 ``["a", "b"]``，
          服务端回 ``unknown model option`` —— 看着像选项不存在，其实是不认识。
        """
        try:
            self._request(
                "session/set_config_option",
                {"sessionId": session_id, "configId": config_id, "value": value},
                timeout=60,
            )
            return True
        except Exception as exc:  # noqa: BLE001
            print(f"[acp] 设 {config_id}={value} 失败：{type(exc).__name__}: {str(exc)[:200]}", flush=True)
            return False

    def prompt(
        self,
        session_id: str,
        text: str,
        on_chunk=None,
        on_tool=None,
        timeout: float = 600.0,
        abort: threading.Event | None = None,
    ) -> str:
        """发一句话，收集回复正文，返回完整文本。

        ``abort`` 置位时抛 :class:`AcpAborted`（带已收到的部分正文）：
        协议里 DSH 没有 cancel 能力，「不再等」是我们唯一能做到的中止。
        """
        col = {"chunks": [], "on_chunk": on_chunk, "on_tool": on_tool}
        self._collector = col
        try:
            self._request(
                "session/prompt",
                {"sessionId": session_id, "prompt": [{"type": "text", "text": text}]},
                timeout=timeout,
                abort=abort,
                partial=col["chunks"],
            )
        finally:
            self._collector = None
        return "".join(col["chunks"]).strip()


class AcpBrain:
    """``Brain`` 接口的 ACP 实现：把消息交给常驻的 DSH 子进程处理。

    结构：**一个 DSH 子进程 + 每个飞书会话一个 DSH session**。

    · 子进程只懒启动一次（第一条消息到达时），代价是一个 node/electron 进程
    · 私聊和群聊各自一个 session，上下文互不串台；换 session 只要一次 RPC
    · DSH 崩了 / session 失效 → 重建子进程再试一次，第二次仍失败才抛给 app.py

    好处：不需要 LLM key（模型在 DSH 里配）、工具/审批/上下文压缩全部复用 DSH。
    """

    mode: BrainMode = BrainMode.ACP

    def __init__(self, cfg: dict, log=print):
        self._cfg = cfg
        self._log = log
        acp_cfg = cfg.get("acp") or {}
        self._verbose = bool(acp_cfg.get("verbose"))
        self._prompt_timeout = float(acp_cfg.get("promptTimeoutSeconds") or 600)
        #: ACP 模式下 DSH 不听 config.json 的 systemPrompt（人设在 DSH 那一侧）。
        #: 仓库根又没有 AGENTS.md，所以把 systemPrompt 作为「长期指令」随该会话
        #: 第一条消息转达一次，否则飞书里会收到 DSH 默认的工程助手人设 + 长回答。
        self._preamble = ""
        if str(acp_cfg.get("preamble", "true")).lower() not in ("false", "0", "off", ""):
            self._preamble = str(acp_cfg.get("preambleText") or cfg.get("systemPrompt") or "").strip()
        self._sess: AcpSession | None = None
        self._sessions: dict[str, str] = {}       # history_key → DSH sessionId
        self._fresh: set[str] = set()             # 新建、还没转过长期指令的会话
        #: history_key → 当前钉的模型（DSH 的 value 原样串，如
        #: '["minimax-cn","MiniMax-M3.1-Flash"]'）
        self._model_of: dict[str, str] = {}
        #: 模型 value（规范化后的紧凑 JSON）→ {"fails": 连续失败次数, "until": 熔断到什么时候,
        #: "half_open": 已到期、正在等看门狗重探}
        #: 熔断期内直接跳过这个模型，不浪费一轮去撞同一面墙
        self._model_fail: dict[str, dict] = {}
        #: history_key → 待切回的模型 value（熔断恢复后排队，切在下一轮开始前）
        self._pending_upgrade: dict[str, str] = {}
        #: 启动探测只做一次
        self._probed = False
        #: 每轮开始前的主动重探：最小间隔（防止把通道打爆）。
        #: ⚠️ 不能写 `or 30` —— 那会把「显式设 0（不限流）」吃掉成 30
        #: （2026-11-18 踩过：设了 0 以为每轮都探，实际 30 秒才探一次）。
        _raw_interval = (cfg.get("acp") or {}).get("modelProbeMinIntervalSec")
        self._probe_min_interval = 30.0 if _raw_interval is None else max(0.0, float(_raw_interval))
        #: 同一时刻只允许一个后台重探在跑
        self._recheck_running = False
        # 进程一起来就探（不等第一条消息）：正常情况消息来得比探测晚，
        # 但**第一条消息也不能白等** —— 探测要赶在它之前跑完。
        # 只有配置了 acp.modelProbes 才探（测试环境不配 → 不会误打网络）。
        if (cfg.get("acp") or {}).get("modelProbes"):
            self._probed = True
            threading.Thread(target=self._probe_models, daemon=True, name="model-probe").start()
        #: 熔断看门狗：熔断到期后主动重探，通了就切回优先模型。
        #: 为什么要它：原来只有「新会话」和「当前模型失败」两处会重新选模型 ——
        #: 一个已经降级到备选通道的长会话，除非重建 session，否则永远回不去。
        #: 2026-11-18 实测 minimax 429 之后，机器人就一直挂在 jiyuanlvdong 上。
        #: modelRecheckSec 显式设 0 = 关掉看门狗（`or 300` 会把 0 吃掉，所以要单独判）
        _recheck_raw = (cfg.get("acp") or {}).get("modelRecheckSec")
        _recheck_sec = 300.0 if _recheck_raw is None else float(_recheck_raw)
        if ((cfg.get("acp") or {}).get("modelProbes") and _recheck_sec > 0):
            threading.Thread(target=self._breaker_watchdog, daemon=True, name="model-breaker").start()
        #: history_key → 这一轮的 abort 开关（/stop 用）。协议里没有 cancel，
        #: 我们能做到的中止是「不再等 + 重启子进程」，顺带把 DSH 正在跑的工具打断
        self._inflight: dict[str, threading.Event] = {}
        self._lock = threading.Lock()

        if str(acp_cfg.get("permissionDefault") or "allow").lower() == "allow":
            self._log(
                "  ⚠️ ACP permissionDefault=allow：DSH 的工具/命令请求会被**自动同意**。"
                "这条路径等于把机器交给模型，只建议 owner 自己用。"
            )

    # ── 参数 ────────────────────────────────────────────────
    def _cwd(self) -> str:
        """DSH 的工作目录：config 指的路径存在才用，否则退回仓库根。

        原来这里 fallback 到写死的 ``E:/code/agents``，macOS 上必然不存在，
        于是 DSH 起来后发现 cwd 无效、报错还绕在子进程那头。
        """
        want = (self._cfg.get("acp") or {}).get("cwd") or str(get_paths().repo_root)
        if Path(want).is_dir():
            return str(want)
        self._log(f"  ACP cwd 不存在：{want}，改用仓库根 {get_paths().repo_root}")
        return str(get_paths().repo_root)

    # ── 懒启动 ──────────────────────────────────────────────
    def _ensure(self, chat_id: str) -> tuple[AcpSession, str]:
        with self._lock:
            sess = self._sess
            if sess is None:
                sess = self._start_locked()
            sid = self._sessions.get(chat_id)
            if not sid:
                sid = sess.new_session()
                self._sessions[chat_id] = sid
                self._fresh.add(chat_id)
                self._log(f"  ACP 会话 {chat_id[:14]}… → {sid[:8]}")
                self._apply_model(sess, sid, chat_id)
            return sess, sid

    # ── 模型选择（以下方法都在 _lock 内调用）────────────────
    #: DSH 的 acp profile 默认走 ``deepseek-official``，那条路要 DEEPSEEK_API_KEY；
    #: 本机只有桌面版登录态（``deepseek-account``），不选它一句都聊不了 ——
    #: session/prompt 直接回 -32603 ``no API key for provider route "deepseek-official"``
    ACCOUNT_PREFERRED = ("deepseek-account",)

    @staticmethod
    def _split_model_value(raw: str) -> tuple[str, str]:
        """DSH 的 model value 是 ``["provider","model"]`` 这种 JSON 串。"""
        try:
            provider, model = json.loads(raw)
            return str(provider), str(model)
        except Exception:  # noqa: BLE001
            return "", ""

    @staticmethod
    def _current_model(sess: AcpSession) -> str:
        return next(
            (o.get("currentValue") or "" for o in (sess.config_options or []) if o.get("id") == "model"),
            "",
        )

    def _match_model(self, want: str, options: list[str]) -> str:
        """把 config 里写给人看的模型名翻译成 DSH 要的 value 原样字符串。

        接受三种写法：完整 value、``provider/model``、只写模型名。
        """
        want = (want or "").strip()
        if not want:
            return ""
        if want in options:
            return want
        parts = [p.strip().lower() for p in re.split(r"[/,，]+", want) if p.strip()]
        for opt in options:
            provider, model = self._split_model_value(opt)
            if not provider:
                continue
            if len(parts) == 1 and model.lower() == parts[0]:
                return opt
            if len(parts) >= 2 and (provider.lower(), model.lower()) == tuple(parts[:2]):
                return opt
        return ""

    def _pick_account_model(self, options: list[str]) -> str:
        for pref in self.ACCOUNT_PREFERRED:
            for opt in options:
                if self._split_model_value(opt)[0].lower() == pref:
                    return opt
        return ""

    # ── 模型选择：优先级 + 熔断 + 自动降级 ──────────────────
    def _model_candidates(self) -> list[str]:
        """配置里的模型优先级。

        支持三种写法：DSH 的原样 value（``["minimax-cn","MiniMax-M3.1-Flash"]``）、
        ``provider/model`` 简写、以及只写模型名。
        """
        acp_cfg = self._cfg.get("acp") or {}
        raw = acp_cfg.get("models")
        if raw is None:
            single = str(acp_cfg.get("model") or "").strip()
            raw = [single] if single else []
        if isinstance(raw, str):
            raw = [raw]
        return [str(x).strip() for x in raw if str(x).strip()]

    @staticmethod
    def _norm_model_key(value: str) -> str:
        """熔断表用的规范 key：把模型 value 归一成紧凑 JSON。

        为什么：DSH 回的 value 可能是 ``["a","b"]``（也可能带空格），而启动探测那边
        是自己拼的 —— 不归一就会出现「熔断记在 A 键、运行时查 B 键」，熔断形同虚设。
        """
        provider, model = AcpBrain._split_model_value(value)
        if provider or model:
            return json.dumps([provider, model], ensure_ascii=False, separators=(",", ":"))
        return value

    @staticmethod
    def _split_model_key(value: str) -> tuple[str, str]:
        """从模型 value（DSH 原样串或规范化串）里拆出 provider 和 model。"""
        return AcpBrain._split_model_value(value)

    def _probe_spec_for(self, value: str) -> dict:
        """这个模型对应的直连探测配置；没有就返回空 dict（说明探不了）。"""
        probes = (self._cfg.get("acp") or {}).get("modelProbes") or {}
        provider, _model = self._split_model_value(value)
        spec = probes.get(provider)
        return spec if isinstance(spec, dict) else {}

    def _model_tripped(self, value: str) -> bool:
        """这个模型是否处于熔断期（连续失败够多次 → 暂时不用它）。

        2026-11-18 改造：到期不再「清零放行」，改成**半开**——
        到期只是「可以重探了」，还得看探测结果：
        - 探得通 → 恢复，并切回优先模型（见 _restore_model）
        - 探不通 → 继续熔断，窗口重新计时
        为什么不能到期就放行：额度/限流这类故障不会自己好，放行等于每轮白撞一次墙。
        没有探测能力的通道（探不了）才退回旧行为：到期直接放行，给它一次机会。
        """
        rec = self._model_fail.get(self._norm_model_key(value))
        if not rec:
            return False
        until = float(rec.get("until") or 0)
        if not until:
            return False
        if time.time() < until:
            return True                       # 熔断中
        # 到期了
        if self._probe_spec_for(value):
            if not rec.get("half_open"):
                # 只在「刚进半开」时记一行：_model_tripped 每轮选模型都会调，
                # 每次都打会把日志刷满；但完全不记，排查时又看不出「到期了在等重探」。
                rec["half_open"] = True       # 半开：等看门狗重探，期间仍然算不可用
                provider, model = self._split_model_value(value)
                self._log(f"  · 半开：{provider}/{model} 熔断到期，等看门狗/下一轮重探"
                          f"（探通才放行，期间仍然跳过）")
            return True
        rec["fails"] = 0                      # 探不了的老路：到期放行
        rec["until"] = 0.0
        rec["half_open"] = False
        return False

    def _trip_model(self, value: str, reason: str, source: str = "") -> None:
        """确定性故障（额度用完/401/模型不存在）→ 直接熔断，不等连续失败计数。

        和 _note_model_failure 的区别：那个是「跑的时候撞上了」，这个是「启动时探到了」，
        没有第二次机会可言 —— 额度用完不会自己好（但会不会自己好由看门狗定期重探说了算）。

        ``source`` 只影响日志措辞：启动探测传 ``"启动探测"``，日志里就能一眼分清
        「一起来就坏了」和「跑着跑着坏了」——2026-11-20 排查「到底切没切回」时，
        日志只有一句「熔断」，看不出是谁触发的，只能翻代码猜。
        """
        acp_cfg = self._cfg.get("acp") or {}
        hold = float(acp_cfg.get("modelFallbackSec") or 1800)
        key = self._norm_model_key(value)
        rec = self._model_fail.setdefault(key, {"fails": 0, "until": 0.0, "half_open": False})
        rec["fails"] = max(int(rec.get("fails", 0)), int(acp_cfg.get("modelFailThreshold") or 2))
        rec["until"] = time.time() + hold
        rec["half_open"] = False
        provider, model = self._split_model_value(value)
        where = f"（{source}）" if source else ""
        self._log(f"  ⚠️ 熔断{where}：{provider}/{model} 不可用（{reason}）→ 跳过它 {int(hold)}s，"
                  f"到期后自动重探")

    def _note_model_failure(self, value: str) -> None:
        """记一次失败；连续到阈值就熔断一段时间。"""
        acp_cfg = self._cfg.get("acp") or {}
        threshold = int(acp_cfg.get("modelFailThreshold") or 2)
        hold = float(acp_cfg.get("modelFallbackSec") or 300)
        key = self._norm_model_key(value)
        rec = self._model_fail.setdefault(key, {"fails": 0, "until": 0.0, "half_open": False})
        rec["fails"] = int(rec.get("fails", 0)) + 1
        if rec["fails"] >= threshold:
            rec["until"] = time.time() + hold
            rec["half_open"] = False
            provider, model = self._split_model_key(value)
            self._log(f"  ⚠️ 模型 {provider}/{model} 连续失败 {rec['fails']} 次 → 熔断 {int(hold)}s，"
                      f"到期后自动重探")

    def _probe_models(self) -> None:
        """后台探测每个候选通道，把额度耗尽/鉴权失败的提前熔断掉。

        为什么必须做：2026-11-18 实测，minimax 额度用完时 DSH 侧要 **~18 秒**才报错
        （pi-ai 内部有重试），而「无感」的要求是用户不该等这 18 秒。
        启动时用最小请求（1 token）直连各通道探一次，坏的就先记进熔断表，
        第一条消息就能直接走能用的通道（实测 24.4s → 5.8s）。
        """
        probes = (self._cfg.get("acp") or {}).get("modelProbes") or {}
        if not probes:
            return

        for want in self._model_candidates():
            provider, model = self._split_model_value(want) if want.startswith("[") else (None, None)
            if not provider:
                # 'provider/model' 简写
                parts = re.split(r"[/,，]+", want)
                provider, model = (parts[0], parts[1]) if len(parts) >= 2 else ("", parts[0])
            spec = probes.get(provider)
            if not spec:
                continue                      # 账号路由等：没法直连探测，交给运行时
            if not os.environ.get(str(spec.get("apiKeyEnv") or ""), "") or not str(spec.get("baseUrl") or ""):
                # 只留一条日志：原来「跳过它」和「熔断」各打一行，同一件事说两遍；
                # 现在把 env 名并进熔断原因，一句话能照做（去补哪个变量）。
                self._trip_model(
                    f'["{provider}","{model}"]',
                    f"缺 key/baseUrl，环境变量 {spec.get('apiKeyEnv') or '?'} 没值",
                    source="启动探测",
                )
                continue
            status, reason = self._probe_channel(provider, model, spec)
            if status == "ok":
                self._log(f"  ✓ 启动探测：{provider}/{model} 可用")
            elif status == "hard":
                self._trip_model(f'["{provider}","{model}"]', reason, source="启动探测")
            else:
                # 网络类错误不能误杀一个可能健康的通道（只记日志，不熔断）
                self._log(f"  ? 启动探测：{provider}/{model} 探测不通（{reason}），先不熔断")

    # ── 熔断看门狗：到期重探 + 切回优先模型 ──────────────────
    def _probe_channel(self, provider: str, model: str, spec: dict) -> tuple[str, str]:
        """直连通道发一个 1 token 的最小请求。

        返回 ``(状态, 原因)``：
        - ``ok``   → 通道活着
        - ``hard`` → 确定性故障（401/402/403/429/额度不足）→ 该熔断
        - ``soft`` → 网络类故障（连不上/超时）→ 启动时不熔断（可能只是抖动），
          但熔断期内重探时按「仍不可用」处理（原来就熔断着，别因为一次网络抖动就放行）

        启动探测和看门狗共用这一段，免得两套探测逻辑越走越偏。
        """
        import json as _json
        import urllib.error
        import urllib.request

        key = os.environ.get(str(spec.get("apiKeyEnv") or ""), "")
        base = str(spec.get("baseUrl") or "")
        if not key or not base:
            return "hard", "缺 key/baseUrl"
        body = _json.dumps({"model": model, "messages": [{"role": "user", "content": "ping"}],
                            "max_tokens": 1}).encode()
        req = urllib.request.Request(base.rstrip("/") + "/chat/completions", data=body,
                                     headers={"Authorization": f"Bearer {key}",
                                              "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                r.read(1)
            return "ok", ""
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:120]
            low = detail.lower()
            if e.code in (401, 402, 403, 429) or "quota" in low or "insufficient" in low:
                return "hard", f"HTTP {e.code} {detail[:60]}"
            return "soft", f"HTTP {e.code}"
        except Exception as exc:  # noqa: BLE001
            return "soft", type(exc).__name__

    def _breaker_watchdog(self) -> None:
        """每隔一段时间重探一次熔断中的通道，通了就切回优先模型。

        为什么必须有：原来只有「新会话」和「当前模型失败」两处会重新选模型 ——
        一个已经降级到备选通道的长会话，除非重建 session，否则永远回不去首选。
        2026-11-18 实测 minimax 撞 429 之后，机器人就一直挂在 jiyuanlvdong 上。
        """
        raw = (self._cfg.get("acp") or {}).get("modelRecheckSec")
        period = 300.0 if raw is None else float(raw)
        period = max(30.0, period)
        while True:
            time.sleep(period)
            try:
                self._recheck_tripped_models()
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ? 熔断看门狗出错（{type(exc).__name__}: {str(exc)[:120]}），下轮再说")

    def _recheck_tripped_models(self, force: bool = False) -> None:
        """对所有到期的熔断做一次重探：通 → 恢复并排队切回；不通 → 继续熔断。

        ``force=True`` = 不看熔断到期时间，**每轮开始前主动重探一次**。
        这是 2026-11-18 按需求加的：原来只有时间到期（modelFallbackSec=1800s）
        才重探，等于「降级后半小时都回不到主提供商」；需求是
        「降级后隔一个回话就重试切回主提供商」。force 模式受
        ``modelProbeMinIntervalSec`` 约束（默认 30s），避免连续发消息时把通道打爆。
        """
        now = time.time()
        due: list[str] = []
        with self._lock:
            for value, rec in list(self._model_fail.items()):
                until = float(rec.get("until") or 0)
                last_probe = float(rec.get("last_probe_at") or 0)
                forced = force and (now - last_probe) >= self._probe_min_interval
                if not until:
                    # 「失败过但还没到熔断阈值」（until=0 且 fails>0）也要重探：
                    # 否则单次失败换过一次模型之后，这个会话会一直赖在备选通道上
                    # 回不去主提供商 —— 2026-11-18 实测到的真漏洞。
                    # 但 fails==0（已经恢复好了）就别再探了：白打一次请求，
                    # 还会在日志里重复刷「熔断恢复」（2026-11-19 查到的噪声）。
                    if forced and int(rec.get("fails") or 0) > 0:
                        due.append(value)
                    continue
                if now >= until or forced:
                    due.append(value)
        for value in due:
            with self._lock:
                key = self._norm_model_key(value)
                if key in self._model_fail:
                    self._model_fail[key]["last_probe_at"] = now
            provider, model = self._split_model_key(value)
            spec = self._probe_spec_for(value)
            if not spec:
                # 探不了（没配 modelProbes）：
                #   · 到期路径：只能放行，靠运行时再试（老行为）
                #   · force 路径（每轮主动重探）：**保持熔断** —— 放行等于熔断形同虚设，
                #     每轮都放行去撞同一面墙，正是 2026-11-18 之前的老毛病
                if not force:
                    self._restore_model(value, "无探测配置，按到期放行")
                continue
            status, reason = self._probe_channel(provider, model, spec)
            if status == "ok":
                self._restore_model(value, "重探通过")
            else:
                self._extend_trip(value, reason)

    def _restore_model(self, value: str, why: str) -> None:
        """熔断恢复：清零熔断表，并给所有「排位靠后」的会话排队切回。"""
        acp_cfg = self._cfg.get("acp") or {}
        on_recover = str(acp_cfg.get("modelRecheckOnRecover", True)).lower() not in (
            "false", "0", "off", "no", "")
        provider, model = self._split_model_key(value)
        with self._lock:
            rec = self._model_fail.get(self._norm_model_key(value))
            if rec is None:
                return
            was_bad = int(rec.get("fails") or 0) > 0 or float(rec.get("until") or 0) > 0
            rec["fails"] = 0
            rec["until"] = 0.0
            rec["half_open"] = False
            if not was_bad:
                # 本来就好着（fails=0 且没熔断）：不重复记日志、不重复排队
                return
            self._log(f"  ✓ 熔断恢复：{provider}/{model} 可用（{why}）")
            if not on_recover:
                return
            target_rank = self._model_rank(value)
            queued = 0
            for chat_id, cur in list(self._model_of.items()):
                if cur and self._model_rank(cur) > target_rank:
                    self._pending_upgrade[chat_id] = value
                    queued += 1
            if queued:
                self._log(f"    → {queued} 个会话将在下一轮开始前切回 {provider}/{model}")

    def _extend_trip(self, value: str, reason: str) -> None:
        """重探仍不通 → 继续熔断，窗口重新计时（不立刻放行去撞墙）。"""
        acp_cfg = self._cfg.get("acp") or {}
        hold = float(acp_cfg.get("modelFallbackSec") or 1800)
        key = self._norm_model_key(value)
        with self._lock:
            rec = self._model_fail.setdefault(key, {"fails": 0, "until": 0.0, "half_open": False})
            rec["fails"] = int(rec.get("fails", 0)) + 1
            rec["until"] = time.time() + hold
            rec["half_open"] = False
            provider, model = self._split_model_key(value)
            self._log(f"  · 重探仍不通：{provider}/{model}（{reason}）→ 继续熔断 {int(hold)}s")

    def _model_rank(self, value: str) -> int:
        """模型在 config.models 里的优先级（数字越小越优先）；不在列表里排最后。"""
        cands = self._model_candidates()
        prov, mod = self._split_model_key(value)
        for i, want in enumerate(cands):
            if want == value:
                return i
            parts = [p.strip().lower() for p in re.split(r"[/,，]+", want) if p.strip()]
            if len(parts) == 1 and mod.lower() == parts[0]:
                return i
            if len(parts) >= 2 and prov.lower() == parts[0] and mod.lower() == parts[1]:
                return i
        return len(cands) + 1

    def _schedule_recheck(self) -> None:
        """后台重探熔断中的通道（不挡这一轮）。

        探针是 1 token 的直连小请求（~0.5s），但**放后台**：
        这一轮照常用当前（备选）通道跑完，用户零等待；
        探通了会在**下一轮开始前**切回主提供商（_maybe_upgrade）。
        """
        with self._lock:
            if self._recheck_running or not self._model_fail:
                return
            self._recheck_running = True

        def run():
            try:
                self._recheck_tripped_models(force=True)
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ? 主动重探出错（{type(exc).__name__}: {str(exc)[:120]}），下轮再说")
            finally:
                with self._lock:
                    self._recheck_running = False

        threading.Thread(target=run, daemon=True, name="model-recheck").start()

    def _maybe_upgrade(self, chat_id: str, sess: AcpSession, sid: str) -> None:
        """熔断恢复后的**主动切回** —— 放在这一轮开始前执行，避免打断正在跑的轮次。

        为什么不放在看门狗线程里直接切：set_config 是一次 RPC，跑到一半换模型
        可能把正在生成的一轮搅乱；排队到下一轮开始前最稳。
        """
        with self._lock:
            target = self._pending_upgrade.pop(chat_id, "")
        if not target:
            return
        cur = self._model_of.get(chat_id) or self._current_model(sess)
        if cur == target:
            return
        provider, model = self._split_model_key(target)
        options = sess.model_options()
        value = self._match_model(f"{provider}/{model}", options) or target
        if not value or not sess.set_config(sid, "model", value):
            with self._lock:
                # 切回失败别把排队条目丢掉：下一次轮次开始前再试一次。
                # （原来 pop 之后失败就永久丢了 —— 2026-11-21 复查发现的窄口子）
                self._pending_upgrade.setdefault(chat_id, target)
            self._log(f"  ? 切回 {provider}/{model} 失败，继续用当前模型；下一次回话再试")
            return
        with self._lock:
            self._model_of[chat_id] = value
        self._log(f"  ACP 切回优先模型 → {provider}/{model}"
                  f"（上一个：{self._split_model_key(cur)[1] or '?'}）")

    def _choose_model(self, options: list[str], skip: str = "") -> str:
        """按配置优先级挑一个可用（没在熔断）的模型。

        优先级全用完 / 全在熔断 → 退回**账号路由**（DSH 登录态，最稳的兜底），
        这也是原来「默认路由没 key 就切账号路由」那个自愈的延续。
        """
        for want in self._model_candidates():
            m = self._match_model(want, options)
            if m and m != skip and not self._model_tripped(m):
                return m
        # ① 兜底：账号路由（跟 DSH 登录态走，最稳）
        fallback = self._pick_account_model(options)
        if fallback and fallback != skip:
            if self._model_candidates():
                fp, fm = self._split_model_value(fallback)
                # 不记这行的话，日志只有「ACP 模型 → deepseek-account/...」，
                # 看不出是「本来就该走账号路由」还是「首选全挂了才退下来」。
                self._log(f"  · 首选模型都不可用（熔断中/未匹配）→ 退回账号路由 {fp}/{fm}")
            return fallback
        # ② 连账号路由就是当前这个 → 随便挑一个还没熔断的别的选项
        for opt in options:
            if opt != skip and not self._model_tripped(opt):
                return opt
        return ""

    def _rank_note(self, value: str) -> str:
        """日志用：「优先级 1/3」—— 一眼看出选的是首选还是降级后的备选。"""
        cands = self._model_candidates()
        rank = self._model_rank(value)
        if cands and rank < len(cands):
            return f"优先级 {rank + 1}/{len(cands)}"
        return ""

    def _apply_model(self, sess: AcpSession, sid: str, chat_id: str = "") -> None:
        """新建会话后把模型钉好：按 config 的优先级挑第一个可用的。

        ``_model_of`` 只记**真的钉上了**的模型：它是「恢复后要不要切回」的判据，
        记错会让会话永远不排队切回（2026-11-21 复查发现的窄口子）。
        """
        acp_cfg = self._cfg.get("acp") or {}
        options = sess.model_options()
        if not options:
            return
        target = self._choose_model(options)
        if not target:
            want = self._model_candidates()
            self._log(f"  ACP 没匹配到可用模型 {want!r}，保持 DSH 默认。可选：{options}")
            if chat_id:
                # 挑不出可用模型 = 会话停在 DSH 默认上。把它记成当前模型，
                # 这样之后任一候选恢复时它会被当成「排位靠后」排队切回。
                self._model_of[chat_id] = self._current_model(sess)
            return
        applied = True
        if target != self._current_model(sess):
            applied = sess.set_config(sid, "model", target)
            if applied:
                provider, model = self._split_model_value(target)
                note = self._rank_note(target)
                self._log(f"  ACP 模型 → {provider}/{model}" + (f"（{note}）" if note else ""))
            else:
                self._log(f"  ACP 模型切换失败（{target}），用 DSH 默认的继续"
                          f"（不把它记成会话模型，否则以后不会排队切回）")
        else:
            note = self._rank_note(target)
            suffix = f"，{note}" if note else ""
            self._log(f"  ACP 模型：{self._split_model_value(target)[1]}"
                      f"（DSH 默认已可用{suffix}）")
        if chat_id and applied:
            self._model_of[chat_id] = target

        effort = str(acp_cfg.get("reasoningEffort") or "").strip()
        if effort and not sess.set_config(sid, "reasoning_effort", effort):
            self._log(f"  ACP reasoning_effort={effort} 设置失败（忽略）")

    def _switch_model(self, chat_id: str, sess: AcpSession, sid: str, reason: str = "") -> str:
        """当前模型出问题了 → 熔断它，换优先级里的下一个。成功返回新模型名。

        ``reason`` 只进日志：原来「换模型」那行只有新旧模型名，原因只有上一行
        「第 N 次失败：...」里有；隔几十行 grep 出来时看不出为什么换，补上这句。
        """
        cur = self._model_of.get(chat_id) or self._current_model(sess)
        if cur:
            self._note_model_failure(cur)
        options = sess.model_options()
        target = self._choose_model(options, skip=cur)
        if not target or target == cur:
            return ""
        if not sess.set_config(sid, "model", target):
            return ""
        self._model_of[chat_id] = target
        provider, model = self._split_model_value(target)
        prev = self._split_model_value(cur)[1] if cur else "?"
        why = " ".join(str(reason or "").split())[:80]
        self._log(f"  ACP 换模型 → {provider}/{model}（上一个：{prev}"
                  + (f"；原因：{why}" if why else "") + "）")
        return f"{provider}/{model}"

    def _switch_account_model(self, chat_id: str) -> str:
        """默认路由缺 key 时的自愈。成功返回模型名，失败返回空串。"""
        with self._lock:
            sess, sid = self._sess, self._sessions.get(chat_id)
            if sess is None or not sid:
                return ""
            target = self._pick_account_model(sess.model_options())
            if not target or target == self._current_model(sess):
                return ""
            if not sess.set_config(sid, "model", target):
                return ""
            self._log(f"  ACP 已切到账号模型 {self._split_model_value(target)[1]}")
            return self._split_model_value(target)[1]

    def _start_locked(self) -> AcpSession:
        acp_cfg = self._cfg.get("acp") or {}
        mcp_url = (self._cfg.get("mcp") or {}).get("url") or "http://127.0.0.1:3000/mcp"
        servers = [{"type": "http", "name": "gateway", "url": mcp_url, "headers": []}]
        self._log("启动 ACP 大脑（dsh --profile acp，DSH 侧决定模型和工具）…")
        sess = AcpSession(
            cwd=self._cwd(),
            mcp_servers=servers,
            dsh_bin=acp_cfg.get("dshBin"),
            profile=acp_cfg.get("profile") or "acp",
            permission_default=acp_cfg.get("permissionDefault") or "allow",
            verbose=self._verbose,
        )
        t0 = time.time()
        sess.start()
        self._sess = sess
        self._log(f"ACP 就绪（{time.time() - t0:.1f}s，入口 {sess.dsh_bin}）")
        return sess

    def _drop(self, chat_id: str | None = None) -> None:
        """丢掉子进程（和它上面所有 session），下一条消息重建。"""
        with self._lock:
            if self._sess is not None:
                try:
                    self._sess.close()
                except Exception:  # noqa: BLE001
                    pass
                self._sess = None
            if chat_id is None:
                self._sessions.clear()
                self._fresh.clear()
            else:
                self._sessions.pop(chat_id, None)
                self._fresh.discard(chat_id)

    # ── Brain 接口 ──────────────────────────────────────────
    def cancel(self, key: str) -> bool:
        """放弃该会话正在等的这一轮（/stop）。没有进行中的一轮就返回 False。"""
        with self._lock:
            abort = self._inflight.get(key)
            if abort is None:
                return False
            abort.set()
            return True

    def busy(self, key: str) -> bool:
        with self._lock:
            return key in self._inflight

    def reply(self, ctx, text: str, on_tool=None) -> str:
        # ACP = 把整台机器交给 DSH（能跑命令、能读写文件），所以必须按角色拦。
        # rbac.yaml 里除 owner 外 allow_acp_brain 都是 false。
        if not getattr(ctx.policy, "allow_acp_brain", False):
            raise PermissionError(
                f"ACP 大脑未对角色「{ctx.role}」开放（rbac.yaml 的 allow_acp_brain=false）。"
            )
        # 按人分桶：同一个群里两个人不再共用一个 DSH session（原来用 chat_id）
        chat_id = ctx.history_key
        # 一轮开始前：后台重探一次熔断中的主通道 —— 「隔一个回话就重试切回主提供商」。
        # 探针在后台跑，这一轮照常用备选通道，不给用户加等待。
        self._schedule_recheck()
        abort = threading.Event()
        with self._lock:
            self._inflight[chat_id] = abort
        last: Exception | None = None
        healed = ""
        attempt = 0

        try:
            while attempt < 3:
                attempt += 1
                # 「这一轮动过手没有」：调过工具、或已经流式出过正文，就**不再自动重发**。
                # 同一条「清理掉推广的」重跑一遍可能把邮件搬两次，代价比一次报错大得多
                state = {"worked": False}

                def report_tool(name: str, args: dict | None = None) -> None:
                    state["worked"] = True
                    # 用 notify_tool 而不是直接 on_tool(name, {})：回调可能是
                    # 1 参的 lambda(n)，硬塞第二个参数会 TypeError 被静默吞掉
                    notify_tool(on_tool, name, args)

                def report_chunk(_text: str) -> None:
                    state["worked"] = True

                try:
                    sess, sid = self._ensure(chat_id)
                    # 熔断恢复后切回优先模型 —— 放在这一轮开始前，别打断正在跑的轮次
                    self._maybe_upgrade(chat_id, sess, sid)
                    prompt_text = text
                    if self._preamble and chat_id in self._fresh:
                        prompt_text = f"（长期指令，不必专门回应这一句）{self._preamble}\n\n{text}"
                    out = sess.prompt(
                        sid,
                        prompt_text,
                        on_tool=report_tool,
                        on_chunk=report_chunk,
                        timeout=self._prompt_timeout,
                        abort=abort,
                    )
                    if out.strip():
                        self._fresh.discard(chat_id)
                        if healed or attempt > 1:
                            self._log(f"  ACP 第 {attempt} 次尝试成功" + (f"（{healed}）" if healed else ""))
                        return out
                    # DSH 回了 stopReason 但没正文（被打断 / 只有思考流）：
                    # 空串会让 app.py 干脆不发消息，飞书那边看起来就是「没反应」
                    last = RuntimeError("DSH 本轮没有输出正文")
                    self._log(f"  ACP 第 {attempt} 次：{last}")
                    break
                except AcpAborted as exc:
                    self._log("  ACP 本轮被 /stop 放弃")
                    partial = (exc.partial or "").strip()
                    # 协议里 DSH 没有 cancel 能力（sessionCapabilities 只有
                    # close/list/resume），所以中止 = 放弃等待 + 重启子进程，
                    # 代价是它正在跑的工具可能被拦腰打断、会话上下文重开
                    self._drop(chat_id)
                    tail = f"\n\n已经回来的部分：\n{partial[:600]}" if partial else ""
                    return ("⏹ 已停止这一轮。" + tail +
                            "\n\n（DSH 的 ACP 不支持 cancel，这里重启了子进程：它正在执行的动作"
                            "可能被打断，本会话上下文也从下一条消息起重新开始。）")
                except Exception as exc:  # noqa: BLE001
                    last = exc
                    self._log(f"  ACP 第 {attempt} 次失败：{type(exc).__name__}: {str(exc)[:300]}")
                    # 「这个模型/通道自己有问题」（没 key、模型名不存在、额度/限流…）：
                    # 熔断它，换优先级里的下一个模型重试。这类错误都发生在
                    # 任何工具跑起来之前，所以重试是安全的。
                    if not state["worked"] and looks_like_model_failure(exc):
                        name = self._switch_model(chat_id, sess, sid, reason=str(exc))
                        if name:
                            healed = f"已换模型 {name}"
                            attempt -= 1          # 这次不算一次失败
                            continue
                    if state["worked"]:
                        break                     # 已经动过手，别重跑
                if attempt < 3:
                    self._drop(chat_id)           # 崩过的子进程 / session 不复用
        finally:
            with self._lock:
                self._inflight.pop(chat_id, None)

        if isinstance(last, RuntimeError) and "没有输出正文" in str(last):
            return "（DSH 这轮没回正文，可能被中断了。再问一次，或 /reset 换个新会话。）"
        raise last if last else RuntimeError("ACP 大脑未知失败")

    def reset(self, chat_id: str) -> None:
        """ACP 模式的「清空上下文」= 这个飞书会话换一个新的 DSH session。"""
        with self._lock:
            if self._sess is None:
                self._sessions.pop(chat_id, None)   # 还没启动，本来就是干净的
                self._fresh.discard(chat_id)
                return
            try:
                sess = self._sess
                sid = sess.new_session()
            except Exception as exc:  # noqa: BLE001
                self._log(f"  ACP /reset 失败，重建子进程：{type(exc).__name__}: {exc}")
                sess = self._start_locked()
                sid = sess.new_session()
            self._sessions[chat_id] = sid
            # 新 session 是张白纸：钉好的模型要重设，长期指令也要重新转达一次
            self._fresh.add(chat_id)
            self._apply_model(sess, sid)
            self._log(f"ACP {chat_id[:14]}… 已切到新会话 {sid[:8]}")

    def close(self) -> None:
        self._drop()


# ── 自测 ────────────────────────────────────────────────────
def _cli_paths(root: Path):
    """把 botcore 的路径指到某个机器人项目上（自测专用）。

    ``botcore/paths.py`` 的规矩是「入口必须先 configure」，而 botcore 又不许
    import 具体机器人项目，所以「用谁的 config.json / rbac.yaml」只能由命令行
    参数告诉它。``ensure()`` 建目录是幂等的，对着真实项目跑不会留脏东西。
    """
    from botcore.paths import BotPaths, configure

    return configure(BotPaths(
        channel="acp-selftest",
        root=root,
        repo_root=root.parents[2] if len(root.parents) > 2 else root,
    ))


def _cli_ctx(rbac_cfg):
    """给自测造一个 RequestContext。

    ``AcpBrain.reply()`` 现在收 ctx —— ACP 等于把整台机器交给 DSH，所以它是**按角色
    整体拦**的（非 owner 直接 PermissionError）。这里必须从该项目的 rbac.yaml 里挑一个
    真开了 ``allow_acp_brain`` 的角色，不能再像以前那样塞个会话 id 字符串进去
    （那只会得到 ``AttributeError: 'str' object has no attribute 'policy'``）。
    """
    from botcore.context import Principal, RequestContext

    name = next((r for r, p in rbac_cfg.roles.items() if p.allow_acp_brain), None)
    if name is None:
        raise RuntimeError(
            f"{rbac_cfg.source} 里没有任何角色开 allow_acp_brain —— ACP 大脑对所有角色都是关的。"
            "要么给 owner 打开，要么把 config.json 的 brain 改回 \"llm\"。"
        )
    return RequestContext(
        principal=Principal(channel="cli", id="selftest", nick="命令行自测"),
        role=name,
        policy=rbac_cfg.role(name),
        chat_id="cli-selftest",
        chat_type="p2p",
    )


def _selftest(argv: list[str] | None = None) -> int:
    """命令行自测，走的就是机器人在用的那条 AcpBrain 链路。

        ../feishu-bot/.venv/bin/python -m botcore.brains.acp "我邮箱有什么新邮件" \\
            --root ../feishu-bot [--verbose]

    ``--root`` 指到某个机器人项目：config.json（DSH 入口 / profile / 模型）和
    rbac.yaml（哪个角色准用 ACP）都从那里读。以前这里写死 ``E:/code/agents`` +
    直接 new AcpSession，后来 ctx 和 ``load_config(path)`` 的签名变了也没跟着改，
    于是「自测」自己先 TypeError / AttributeError —— 自测跑不通，就等于没测。
    """
    from botcore import rbac as rbac_mod

    argv = sys.argv[1:] if argv is None else list(argv)
    verbose = "--verbose" in argv
    rest = [a for a in argv if a != "--verbose"]

    root = Path.cwd()
    if "--root" in rest:
        i = rest.index("--root")
        if i + 1 >= len(rest):
            print("用法：--root <机器人项目目录>，例如 --root ../feishu-bot")
            return 2
        root = Path(rest[i + 1])
        rest = rest[:i] + rest[i + 2:]
    root = root.resolve()

    conf = root / "config.json"
    if not conf.is_file():
        print(f"找不到 {conf}。用 --root 指到机器人项目目录（那里有 config.json 和 rbac.yaml）")
        return 2

    question = next((a for a in rest if not a.startswith("--")), "用一句话说你好")
    paths = _cli_paths(root)
    cfg = load_config(conf)
    if verbose:
        cfg.setdefault("acp", {})["verbose"] = True
    rbac_cfg = rbac_mod.get()
    ctx = _cli_ctx(rbac_cfg)
    print(f"以角色「{ctx.role}」自测 ACP 大脑（项目 {paths.root}，profile={cfg.get('acp', {}).get('profile')}）",
          flush=True)

    brain = AcpBrain(cfg, log=lambda *a: print("[selftest]", *a, flush=True))
    t0 = time.time()
    print(f"提问：{question}\n--- 回复 ---", flush=True)
    reply = brain.reply(
        ctx,
        question,
        on_tool=lambda n, a: print(f"\n[工具] {n} {str(a)[:60]}", flush=True),
    )
    print("\n--- 结束 ---")
    print(f"回复 {len(reply)} 字符，总耗时 {time.time() - t0:.1f}s\n{reply}", flush=True)
    brain.close()
    return 0 if reply.strip() else 1


if __name__ == "__main__":
    sys.exit(_selftest())
