"""
消息流水线：通道无关的唯一入口

为什么要有这一层
────────────────
飞书和 QQ 的差异只在「怎么收、怎么发」，之后的判断完全相同：
「这人是谁 → 他是什么角色 → 额度够不够 → 是命令还是对话 → 交给大脑 → 记审计」。
以前这些判断散在 app.py 的 process_message 里，加第二个通道就得复制一份，
复制出来的两份迟早不一致——而权限判断不一致就是漏洞。

所以：通道只提供 (InboundMessage, send 回调)，其余全在这里。
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Callable

from botcore import principal_token
from botcore import rbac as rbac_mod
from botcore.brains.base import create_brain
from botcore.config import read_env_file
from botcore.grants import AuthzStore
from botcore.mcp_client import McpToolbox
from botcore.audit import Audit
from botcore.confirm import PendingStore
from botcore.context import Principal, RequestContext
from botcore.gate import LOCAL_TOOL_NAMES, ToolGate
from botcore.identity import IdentityStore
from botcore.limiter import UsageLedger
from botcore.paths import get_paths
from botcore.progress import ToolProgress
from botcore.schemas import BrainMode, InboundMessage
from botcore.tools.local import LocalTools

__all__ = ["Pipeline"]

HELP_TEXT = (
    "可用命令：\n"
    "/who [id]   看我的角色与权限（看别人仅主人）\n"
    "/tools      看我能用哪些工具\n"
    "/usage      看今日用量\n"
    "/pending    看我的待确认动作\n"
    "记：<内容>   写进今日日志（也可用 /log）\n"
    "/request <能力> [理由]  申请临时权限（默认 24 小时）\n"
    "/reset      清空我的上下文\n"
    "/stop       停止正在跑的这一轮（长任务用）\n"
    "yes <id>    确认执行（写/删/发送类需要）\n"
    "no <id>     放弃待确认动作\n"
    "\n管理员：\n"
    "/grant <id> [角色|通配] [24h|7d|perm]  提角色或授临时能力\n"
    "/revoke <id> [通配]   降角色 / 撤能力\n"
    "/ban <id> [天数] [理由]  /unban <id>\n"
    "/audit user <id> [n]  按人查审计\n"
    "/pending     （含待审申请，回 yes <码> 批准）\n"
    "首次上线（QQ）：/claim <config.json 里的 claimToken>"
)


class Pipeline:
    def __init__(self, cfg: dict, brain=None, log: Callable[..., Any] = print):
        self.cfg = cfg
        self._log = log

        self.identities = IdentityStore()
        self.audit = Audit()
        self.ledger = UsageLedger()
        self.pending = PendingStore()
        self.local = LocalTools(self.ledger, log=log)
        self.authz = AuthzStore()

        #: rbac.yaml 每次裁决现读（mtime 热加载）
        self.rbac = rbac_mod.get
        # P3 签名密钥：环境变量优先，其次机器人的 .env（qq 用 .env.qq，飞书 .env.local）。
        # 读不到就是空串 —— gate 对 principal_tokens 开着的配置按 fail-closed 拒绝。
        try:
            env = read_env_file(get_paths().env)
        except RuntimeError:
            env = {}
        self.secret = os.environ.get(principal_token.SECRET_ENV) or env.get(principal_token.SECRET_ENV) or ""
        self.gate = ToolGate(
            self.rbac, self.pending, self.audit, log, secret=self.secret,
            grants_provider=lambda ch, pid: tuple(
                g["pattern"] for g in self.authz.active_grants(ch, pid)
            ),
        )

        #: 老配置里 allowedOpenIds 是唯一白名单，迁移成「这些人自动是 owner」，
        #: 否则升级那一刻你自己会从 owner 掉成 guest。
        self.bootstrap_owners = tuple(str(x) for x in (cfg.get("allowedOpenIds") or []))

        #: 同一会话（history_key）的 turn 串行锁。
        #: 2026-11-13：原来每条消息各起一个线程直接进大脑 —— 两条消息同时进来时，
        #: ACP 的 AcpSession._collector 是**单槽位**，第二个 turn 会把收集器顶掉，
        #: 第一个 turn 的正文流被投进第二个 turn → 回复残缺/串味（用户看着像「消息堵住了」）。
        #: 这里按会话串行；排队时先告诉用户，别让它看起来像卡死。
        self._turn_locks: dict[str, threading.Lock] = {}

        #: 大脑必须拿到门才建：它要在执行工具前问「这个角色能不能用」。
        #: 传了 brain 就用传的（测试/替换用），否则按 config.json 造。
        self.brain = brain if brain is not None else create_brain(
            cfg, log=log, gate=self.gate, local=self.local, rbac_provider=self.rbac
        )

    @staticmethod
    def _scope_summary(ctx, cfg) -> str:
        """给 /who 补一句「你能碰谁的数据」，把硬边界的结论说清楚。"""
        if not getattr(cfg, "enforce_scope", False):
            return ""
        if ctx.role == "owner":
            return "数据域：owner（邮箱 / Notion / 知识库均可访问）"
        return "数据域：无 owner 域访问（邮箱 / Notion / 知识库均不可用）"

    # ── 入口 ────────────────────────────────────────────────
    def handle(self, msg: InboundMessage, send: Callable[[str], bool]) -> None:
        cfg = self.rbac()
        channel = getattr(msg, "channel", "feishu")
        nick = getattr(msg, "nick", "") or ""

        role, is_new = self.identities.resolve(
            channel, msg.sender_id, nick,
            default_role=cfg.default_role,
            owner_ids=cfg.owners,
            bootstrap_owner_ids=self.bootstrap_owners,
        )
        principal = Principal(channel=channel, id=msg.sender_id, nick=nick)

        # 角色基线 + yaml 按人覆盖 + grants.db 临时授权（24h 那种）：
        # ctx.policy 从 RolePolicy 变成 EffectivePolicy，字段名保持一致
        # （tools/local_tools/max_tool_calls/...），大脑侧无需改动。
        grant_patterns = tuple(
            g["pattern"] for g in self.authz.active_grants(channel, msg.sender_id)
        )
        eff = cfg.effective(role, principal.key, extra_allow=grant_patterns)
        ctx = RequestContext(
            principal=principal,
            role=eff.role,
            policy=eff,
            chat_id=msg.chat_id,
            chat_type=msg.chat_type,
            message_id=msg.message_id,
        )

        # ── 封禁优先于一切（包括命令） ──────────────────────
        # 一条固定话术就够：再多解释都是给滥用者当反馈回路。
        banned, why = self.authz.is_banned(channel, msg.sender_id)
        if banned:
            send("你已被禁止使用本机器人。" + (f"（{why}）" if why else ""))
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=0, ms=0, note="banned")
            return

        if is_new:
            self.audit.decision(kind="first_contact", channel=channel,
                                principal=msg.sender_id, role=ctx.role, nick=nick)
            self._log(f"  🆕 新用户登记：{channel}:{msg.sender_id} → {role}")

        # 顺手清理过期确认
        expired = self.pending.expire(cfg.confirm_ttl)
        if expired:
            self._log(f"  ⌛ {expired} 条待确认已过期")

        text = (msg.text or "").strip()
        if not text:
            return

        # ── 命令优先于模型 ──────────────────────────────────
        if self._handle_command(ctx, text, send):
            return

        # ── 熔断 / 预算 / 频次 ──────────────────────────────
        open_, remaining, reason = self.ledger.circuit()
        if open_:
            send(f"⏸ 暂时不可用：{reason or '模型额度熔断'}，约 {remaining} 秒后恢复。")
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=len(text), ms=0, note="circuit_open")
            return

        over, why = self.ledger.over_budget(cfg.max_tokens_per_day)
        if over:
            send(f"⏸ 今日额度已用完（{why}）。明天再来，或找管理员调整预算。")
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=len(text), ms=0, note="budget_exceeded")
            return

        allowed, why = self.ledger.allow_message(ctx.principal.key, ctx.policy.msgs_per_hour)
        if not allowed:
            send(f"⏸ 发得太快了：{why}。")
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=len(text), ms=0, note="rate_limited")
            return

        # ── 每人每日 token 估算（开放聊天的成本闸门；0 = 不限） ──
        if ctx.policy.tokens_per_day > 0:
            used = self.ledger.user_tokens_today(ctx.principal.key)
            if used >= ctx.policy.tokens_per_day:
                send("⏸ 你今天的对话额度已用完，明天自动恢复。")
                self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                                   chat_id=msg.chat_id, text_len=len(text), ms=0, note="user_budget")
                return

        # ── ACP 大脑是按角色整体拦的 ────────────────────────
        # ACP 模式下工具由 DSH 子进程直接调网关，**不经过我们的 ToolGate**，
        # 所以工具白名单对它无效。唯一可靠的办法是按角色整体拦（rbac.yaml
        # 的 allow_acp_brain），并且给用户一句能照做的提示，而不是抛异常。
        if getattr(self.brain, "mode", None) is BrainMode.ACP and not ctx.policy.allow_acp_brain:
            send(
                "当前机器人使用 ACP 大脑（把整台机器交给 DSH），只对 owner 开放。\n"
                "要给其他人用，请在 rbac.yaml 里为这个角色打开 allow_acp_brain（不建议）；"
                "或用 register_brain 接一个新的、带权限门的驱动"
                "（brain=llm 已于 2026-11-18 删除，别再让用户改成它）。"
            )
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=len(text), ms=0, note="acp_role_denied")
            return

        # ── 交给大脑 ────────────────────────────────────────
        self.ledger.note_message(ctx.principal.key)
        started = time.time()
        # 长任务（实测 ACP 一轮 3m48s）期间飞书不能全静默：把工具事件折成少量
        # 进度消息 + 心跳。回调本身照常写本地日志，飞书只发得出去的那几条。
        # 同一会话串行：排队时先告诉用户，再等锁。
        # 顺序很重要 —— 先拿锁再开心跳，否则排队等待期间会误发「仍在处理」
        turn_lock = self._turn_locks.setdefault(ctx.history_key, threading.Lock())
        if not turn_lock.acquire(blocking=False):
            send("⏳ 上一轮还没跑完，这条排在它后面（想中止用 /stop）。")
            turn_lock.acquire()
        prog = ToolProgress(
            lambda body: send(str(body)),
            self._log,
            first_delay=float(self.cfg.get("progressFirstDelay") or 3.0),
            min_interval=float(self.cfg.get("progressMinInterval") or 6.0),
            max_lines=int(self.cfg.get("progressMaxLines") or 4),
            heartbeat=float(self.cfg.get("progressHeartbeatSeconds") or 60.0),
        )
        prog.start()
        try:
            reply = self.brain.reply(ctx, text, on_tool=prog)
        except PermissionError as exc:
            # 大脑自己拒绝（例如 ACP 未对该角色开放）：这不是故障，是策略
            send(f"没有权限：{exc}")
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=len(text), ms=0, note="brain_permission")
            return
        except Exception as exc:  # noqa: BLE001
            self._log(f"  ✗ 大脑异常：{type(exc).__name__}: {exc}")
            self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                               chat_id=msg.chat_id, text_len=len(text),
                               ms=int((time.time() - started) * 1000), note=f"error:{type(exc).__name__}")
            self._maybe_trip(exc)
            send(f"出错了（{type(exc).__name__}）。可以把问题拆小一点再试。")
            return
        finally:
            prog.stop()          # 心跳线程必须停，否则回答之后还在往飞书发「仍在处理」
            turn_lock.release()

        elapsed = int((time.time() - started) * 1000)
        if prog.calls:
            # 注意：这是 DSH 推来的事件数，**不等于真实工具调用数**（DSH 的通知不完整，
            # 实测同一类问题一次推 7 个、一次只推 1 个）。真数要去看网关的 agw.out
            self._log(f"  本轮工具事件（DSH 推的，不完整）：{prog.note()}（{elapsed // 1000}s）")
        est = max(1, (len(text) + len(reply or "")) // 2)
        self.ledger.add_tokens(est)
        if ctx.policy.tokens_per_day > 0:
            self.ledger.add_user_tokens(ctx.principal.key, est)
        self.audit.message(channel=channel, principal=msg.sender_id, role=ctx.role,
                           chat_id=msg.chat_id, text_len=len(text), ms=elapsed,
                           reply_len=len(reply or ""))
        if reply:
            send(reply)


    # ── 每日日志 ────────────────────────────────────────────
    def _append_daily_log(self, ctx: RequestContext, text: str) -> tuple[str, int]:
        """把一句话追加到 vault `_系统/日志/YYYY-MM-DD.md`，返回（路径, 今日条数）。

        用纯文本追加而不是 SQLite：这些内容你要在 Obsidian 里读、要能被
        obsidian_obsidian_search_notes 搜到，落成 .md 才有这两个好处。
        """
        import datetime as _dt

        from botcore.paths import get_paths

        folder = get_paths().daily_dir
        folder.mkdir(parents=True, exist_ok=True)
        day = _dt.date.today().isoformat()
        path = folder / f"{day}.md"

        stamp = _dt.datetime.now().strftime("%H:%M")
        line = f"- {stamp} [{ctx.principal.channel}] {text}"

        if not path.exists():
            path.write_text(f"# {day} 日志\n\n{line}\n", encoding="utf-8")
            return f"{path}", 1

        content = path.read_text(encoding="utf-8")
        count = sum(1 for ln in content.splitlines() if ln.startswith("- ")) + 1
        if not content.endswith("\n"):
            content += "\n"
        path.write_text(content + line + "\n", encoding="utf-8")
        return f"{path}", count

    # ── 熔断判定 ────────────────────────────────────────────
    def _maybe_trip(self, exc: Exception) -> None:
        detail = f"{type(exc).__name__}: {exc}".lower()
        if "429" in detail or "rate_limit" in detail or "token plan" in detail or "quota" in detail:
            cfg = self.rbac()
            until = self.ledger.trip(cfg.circuit_open_seconds, "模型额度耗尽/限流（429）")
            self.audit.event("circuit", reason="429", until=until)
            self._log(f"  🔥 触发熔断，{cfg.circuit_open_seconds}s 内不再调用模型")

    # ── 命令 ────────────────────────────────────────────────
    def _handle_command(self, ctx: RequestContext, text: str, send: Callable[[str], bool]) -> bool:
        raw = text.strip()
        low = raw.lower()
        parts = raw.split()
        cmd = parts[0].lower() if parts else ""

        if low in ("/help", "help", "帮助"):
            send(HELP_TEXT)
            return True

        if cmd in ("/who", "/whoami"):
            cfg = self.rbac()
            # 他人档案仅管理员可查（/who <id>）
            if len(parts) > 1 and ctx.policy.can_admin:
                target_channel, target_id = self._split_target(parts[1], ctx)
                send(self._describe_target(cfg, target_channel, target_id))
                return True
            body = self.local.call("whoami", {}, ctx)
            grants = self.authz.active_grants(ctx.principal.channel, ctx.principal.id)
            extra = ""
            if grants:
                rows = [f"{g['pattern']}"
                        + ("（永久）" if not g["expires_at"]
                           else f"（剩 {max(0, int(g['expires_at'] - time.time())) // 3600} 小时）")
                        for g in grants]
                extra = "\n生效中的临时授权：" + "，".join(rows)
            scope = self._scope_summary(ctx, cfg)
            send(body + extra + ("\n" + scope if scope else ""))
            return True

        if cmd == "/tools":
            cfg = self.rbac()
            policy = ctx.policy
            mcp = list(policy.tools) or ["（无）"]
            local = list(policy.local_tools) or ["（无）"]
            extra = []
            if policy.allow:
                extra.append(f"额外放行：{', '.join(policy.allow)}")
            if policy.deny:
                extra.append(f"显式拒绝：{', '.join(policy.deny)}")
            send(
                f"角色：{ctx.role}\n"
                f"MCP 通配：{', '.join(mcp)}\n"
                f"本地工具：{', '.join(local)}\n"
                + ("\n".join(extra) + "\n" if extra else "")
                + f"写/删/发送类需二次确认：{len(cfg.confirm_patterns)} 条规则"
            )
            return True

        if cmd == "/usage":
            # 用量里有全局 token 消耗与熔断状态，只给管理员看
            if not getattr(ctx.policy, "can_admin", False):
                send("这个命令仅限主人。")
                return True
            send(self.local.call("usage", {}, ctx))
            return True

        if cmd == "/reset":
            self.brain.reset(ctx.history_key)
            send("上下文已清空。")
            return True

        if cmd in ("/stop", "/cancel", "停", "停止"):
            # 命令在模型之前处理，所以「正在跑 3 分钟」时这条一定进得来
            cancel = getattr(self.brain, "cancel", None)
            if not callable(cancel):
                send("当前大脑不支持中止。可以 /reset 换个新会话（正在跑的那轮仍会跑完）。")
                return True
            if cancel(ctx.history_key):
                self.audit.event("stop", channel=ctx.principal.channel,
                                 principal=ctx.principal.id, role=ctx.role)
                send("⏹ 已请求停止这一轮（下一个等待切片就生效，≤0.5s）。"
                     "DSH 的 ACP 协议没有 cancel，所以是直接重启子进程："
                     "它正在执行的动作可能被拦腰打断，本会话上下文从下一条消息起重新开始。")
            else:
                send("现在没有进行中的任务。")
            return True

        if cmd in ("/pending", "/confirm"):
            rows = self.pending.list_for(ctx.principal.channel, ctx.principal.id, limit=5)
            lines = []
            # owner 顺带看到待审申请 —— QQ 是被动回复，没法主动推「审批卡片」，
            # 所以审批入口就挂在 owner 自己的 /pending 里
            if ctx.policy.can_admin:
                reqs = self.authz.list_pending_requests(limit=5)
                if reqs:
                    lines.append("待审权限申请：")
                    for r in reqs:
                        lines.append(f"\n#{r['id']}  {r['channel']}:{r['principal']}"
                                     f"  申请 {r['pattern']}  「{(r['reason'] or '')[:60]}」")
                    lines.append("\n回复「yes <码>」批准（默认 24 小时），「no <码>」拒绝。")
            if not rows and len(lines) <= 1:
                send("\n".join(lines) if lines else "没有待确认的动作。")
                return True
            lines.append("待确认动作：")
            for r in rows:
                preview = json.dumps(r["args"], ensure_ascii=False)[:120]
                lines.append(f"\n{r['id']}  {r['tool']}  {preview}")
            lines.append("\n回复「yes <id>」执行，「no」放弃。")
            send("\n".join(lines))
            return True

        if cmd in ("yes", "/yes", "y", "好", "确认") or (cmd == "no" or low in ("no", "/no", "取消", "算了")):
            self._handle_confirm(ctx, low, parts, send)
            return True

        # ── 每日日志：命令级，不走模型 ──────────────────────
        # 为什么不做成工具：走工具要过「二次确认」（append_note 命中 confirm），
        # 每天记一条还要回 yes 太烦；而且记日志不需要推理，白花 token。
        # 命中前缀就直写文件，0 成本、不会因为模型限流而丢。
        log_prefixes = ("记:", "记：", "/log", "/记")
        if raw.startswith(log_prefixes):
            # 日志是写入你的知识库：只给管理员（owner）。否则任何陌生人
            # 都能往 daily/ 里灌内容——这是必须挡住的一条写路径。
            if not ctx.policy.can_admin:
                self.audit.decision(kind="daily_log_denied", channel=ctx.principal.channel,
                                    principal=ctx.principal.id, role=ctx.role)
                send("只有 owner 能写日志。")
                return True
            body = raw
            for pre in log_prefixes:
                if body.startswith(pre):
                    body = body[len(pre):]
                    break
            body = body.strip()
            if not body:
                send("用法：记：今天做了什么（后面直接写内容）")
                return True
            if len(body) > 500:
                body = body[:500] + "…"
            path, count = self._append_daily_log(ctx, body)
            self.audit.decision(kind="daily_log", channel=ctx.principal.channel,
                                principal=ctx.principal.id, chars=len(body))
            send(f"✅ 已记（今日第 {count} 条）\n{path}")
            return True

        if cmd == "/claim":
            # 口令会留在群聊记录里被围观，认领只允许私聊
            if ctx.chat_type != "p2p":
                self.audit.decision(kind="claim_denied", channel=ctx.principal.channel,
                                    principal=ctx.principal.id, reason="group_chat")
                send("认领请在私聊里进行（口令不该出现在群里）。")
                return True
            # QQ 的 openid 事先拿不到（只能从事件里取），所以第一次上线时
            # 「谁是 owner」是无解的。这里用一次性口令解决：
            #   /claim <config.json 里的 claimToken>
            # 且只在还没有任何 owner 时有效——被抢注后无法再次认领。
            token = str(self.cfg.get("claimToken") or "")
            if not token:
                send("没有配置 claimToken，无法认领。请先在 config.json 里设置一个随机串。")
                return True
            if self.identities.by_role("owner", limit=1):
                send("已经存在 owner，认领关闭。如需换人，用 owner 的 /grant。")
                self.audit.decision(kind="claim_denied", channel=ctx.principal.channel,
                                    principal=ctx.principal.id, reason="owner_exists")
                return True
            if len(parts) < 2 or parts[1] != token:
                self.audit.decision(kind="claim_denied", channel=ctx.principal.channel,
                                    principal=ctx.principal.id, reason="bad_token")
                send("口令不对。用法：/claim <认领口令>")
                return True
            self.identities.set_role(ctx.principal.channel, ctx.principal.id, "owner")
            self.audit.decision(kind="claim", channel=ctx.principal.channel,
                                principal=ctx.principal.id, role="owner")
            send("✅ 已认领为 owner。用 /tools 看权限，/help 看命令。")
            return True

        if cmd == "/grant":
            if not self._require_admin(ctx, send):
                return True
            if len(parts) < 2:
                send("用法：/grant <id 或 channel:id> [角色 | 工具通配] [24h|7d|perm]\n"
                     "  给角色：/grant ou_friend trusted\n"
                     "  给临时能力（默认 24 小时）：/grant qq:123 reminders_* 7d")
                return True
            target_channel, target_id = self._split_target(parts[1], ctx)
            cfg = self.rbac()
            third = parts[2] if len(parts) > 2 else "trusted"
            if third in cfg.roles:
                role = third
                created = self.identities.set_role(target_channel, target_id, role)
                self.audit.decision(kind="grant", channel=ctx.principal.channel,
                                    principal=ctx.principal.id,
                                    target=f"{target_channel}:{target_id}", role=role, created=created)
                send(f"已把 {target_channel}:{target_id} 设为 {role}" + ("（新建记录）" if created else ""))
                return True
            # 不在角色表里 → 按临时能力授权
            pattern, err = self._normalize_pattern(cfg, third)
            if err:
                send(err)
                return True
            ttl, err = self._parse_ttl(" ".join(parts[3:]), cfg.requests_max_ttl_hours)
            if err:
                send(err)
                return True
            self.authz.grant(channel=target_channel, principal=target_id, pattern=pattern,
                            granted_by=f"{ctx.principal.channel}:{ctx.principal.id}",
                            ttl_seconds=ttl)
            self.audit.decision(kind="grant_created", channel=ctx.principal.channel,
                                principal=ctx.principal.id,
                                target=f"{target_channel}:{target_id}", pattern=pattern,
                                ttl_hours=round(ttl / 3600) if ttl else None)
            left = "永久" if not ttl else f"{round(ttl / 3600)} 小时"
            send(f"已给 {target_channel}:{target_id} 授权 {pattern}（{left}）。")
            return True

        if cmd == "/revoke":
            if not self._require_admin(ctx, send):
                return True
            if len(parts) < 2:
                send("用法：/revoke <id 或 channel:id> [工具通配]\n"
                     "  带通配只撤这个能力；不带则把角色降回默认。")
                return True
            target_channel, target_id = self._split_target(parts[1], ctx)
            if len(parts) > 2:
                n = self.authz.revoke(channel=target_channel, principal=target_id,
                                      pattern=parts[2])
                self.audit.decision(kind="grant_revoked", channel=ctx.principal.channel,
                                    principal=ctx.principal.id,
                                    target=f"{target_channel}:{target_id}", pattern=parts[2], count=n)
                send(f"已撤销 {target_channel}:{target_id} 的 {parts[2]}（{n} 条）。")
                return True
            role = self.rbac().default_role
            self.identities.set_role(target_channel, target_id, role)
            self.authz.revoke(channel=target_channel, principal=target_id)
            self.audit.decision(kind="revoke", channel=ctx.principal.channel,
                                principal=ctx.principal.id,
                                target=f"{target_channel}:{target_id}", role=role)
            send(f"已把 {target_channel}:{target_id} 降回 {role}，临时授权全部撤销。")
            return True

        if cmd == "/request":
            self._request(ctx, parts, send)
            return True

        if cmd == "/ban":
            if not self._require_admin(ctx, send):
                return True
            if len(parts) < 2:
                send("用法：/ban <id 或 channel:id> [天数，缺省永久] [理由]")
                return True
            target_channel, target_id = self._split_target(parts[1], ctx)
            ident = self.identities.get(target_channel, target_id)
            if (ident and ident["role"] == "owner") or target_id in self.rbac().owners:
                send("不能封禁 owner。")
                return True
            days: float | None = None
            if len(parts) > 2:
                try:
                    days = float(parts[2].rstrip("d天"))
                    if days <= 0:
                        days = None
                except ValueError:
                    send("天数要写数字，例如 /ban qq:123 3")
                    return True
            reason = " ".join(parts[3:])
            self.authz.ban(channel=target_channel, principal=target_id, days=days, reason=reason)
            self.audit.decision(kind="ban", channel=ctx.principal.channel,
                                principal=ctx.principal.id,
                                target=f"{target_channel}:{target_id}",
                                days=days, reason=reason)
            send(f"已封禁 {target_channel}:{target_id}"
                 + (f" {days:g} 天" if days else "（永久）") + "。")
            return True

        if cmd == "/unban":
            if not self._require_admin(ctx, send):
                return True
            if len(parts) < 2:
                send("用法：/unban <id 或 channel:id>")
                return True
            target_channel, target_id = self._split_target(parts[1], ctx)
            ok = self.authz.unban(channel=target_channel, principal=target_id)
            self.audit.decision(kind="unban", channel=ctx.principal.channel,
                                principal=ctx.principal.id, target=f"{target_channel}:{target_id}")
            send("已解封。" if ok else "这个人本来就没被封。")
            return True

        if cmd == "/audit":
            if not self._require_admin(ctx, send):
                return True
            if len(parts) > 1 and parts[1] == "user":
                if len(parts) < 3:
                    send("用法：/audit user <id 或 channel:id> [条数]")
                    return True
                target_channel, target_id = self._split_target(parts[2], ctx)
                n = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 20
                rows = self.audit.tail(n=n, principal=(target_channel, target_id))
                if not rows:
                    send("这个人近三天没有审计记录。")
                    return True
                lines = [f"{target_channel}:{target_id} 最近 {len(rows)} 条："]
                lines += self._render_audit(rows)
                send("\n".join(lines))
                return True
            n = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 10
            rows = self.audit.tail(n=n)
            if not rows:
                send("今天还没有审计记录。")
                return True
            lines = [f"最近 {len(rows)} 条审计："]
            lines += self._render_audit(rows)
            send("\n".join(lines))
            return True

        if cmd == "/pending_all":
            if not self._require_admin(ctx, send):
                return True
            counts = self.identities.counts()
            send("身份统计：" + "，".join(f"{k}={v}" for k, v in counts.items()))
            return True

        return False

    # ── 确认执行 ────────────────────────────────────────────
    def _handle_confirm(self, ctx: RequestContext, low: str, parts: list[str],
                        send: Callable[[str], bool]) -> None:
        cfg = self.rbac()
        if low.startswith("no") or low in ("取消", "算了"):
            rows = self.pending.list_for(ctx.principal.channel, ctx.principal.id)
            if len(parts) > 1:
                cid = parts[1].upper()
                row = self.pending.get(cid)
                # 只能取消自己的；owner 额外可以拒掉别人的申请
                if row and (row["channel"], row["principal"]) == (ctx.principal.channel, ctx.principal.id):
                    self.pending.close(cid, "cancelled")
                    self.audit.decision(kind="cancel", channel=ctx.principal.channel,
                                        principal=ctx.principal.id, confirm_id=cid)
                    send(f"已放弃 {cid}。")
                    return
                if self._decide_request(ctx, cid, send, approve=False):
                    return
                send("没有这条待确认动作（可能已过期，或不是你的）。")
                return
            if not rows:
                send("没有待确认的动作。")
                return
            self.pending.close(rows[0]["id"], "cancelled")
            self.audit.decision(kind="cancel", channel=ctx.principal.channel,
                                principal=ctx.principal.id, confirm_id=rows[0]["id"])
            send(f"已放弃 {rows[0]['id']}。")
            return

        cid = parts[1].upper() if len(parts) > 1 else ""
        row = None
        if cid:
            row = self.pending.take(cid, channel=ctx.principal.channel, principal=ctx.principal.id)
        else:
            latest = self.pending.latest_for(ctx.principal.channel, ctx.principal.id)
            if latest:
                row = self.pending.take(latest["id"], channel=ctx.principal.channel, principal=ctx.principal.id)

        if not row:
            # 不是待确认动作 → owner 看看是不是申请码（yes <码> = 批准）
            if cid and self._decide_request(ctx, cid, send, approve=True):
                return
            send("找不到这条待确认动作（可能已过期、已处理，或不是你的）。")
            self.audit.decision(kind="confirm_invalid", channel=ctx.principal.channel,
                                principal=ctx.principal.id, confirm_id=cid or "(latest)")
            return

        # 角色可能已经被降级：执行前再查一次
        if not cfg.allows(ctx.policy, row["tool"]) and row["tool"] not in LOCAL_TOOL_NAMES:
            send(f"你的角色已无权执行 {row['tool']}，已作废。")
            self.pending.close(row["id"], "revoked")
            return

        send(f"执行中：{row['tool']} …")
        try:
            result = self._execute(ctx, row["tool"], row["args"])
        except Exception as exc:  # noqa: BLE001
            self.audit.decision(kind="confirm_exec", channel=ctx.principal.channel,
                                principal=ctx.principal.id, confirm_id=row["id"],
                                tool=row["tool"], ok=False, reason=type(exc).__name__)
            send(f"执行失败：{type(exc).__name__}: {str(exc)[:180]}")
            return

        self.audit.decision(kind="confirm_exec", channel=ctx.principal.channel,
                            principal=ctx.principal.id, confirm_id=row["id"],
                            tool=row["tool"], ok=True, result_len=len(result or ""))
        send(f"已执行 {row['tool']}。\n结果摘要：{(result or '')[:300]}")

    def _execute(self, ctx: RequestContext, tool: str, args: dict) -> str:
        """真正执行一个工具。本地工具走 LocalTools，其余走 MCP 网关。"""
        if tool in LOCAL_TOOL_NAMES:
            return self.local.call(tool, args, ctx)

        mcp_cfg = self.cfg.get("mcp") or {}
        url = mcp_cfg.get("url")
        if not url:
            raise RuntimeError("MCP 未配置")
        # 挂起确认的工具在执行前补签名（decide 只在放行时注入，
        # 而这条路径的参数是落库时冻结的那份）
        self.gate.inject(ctx, tool, args)
        started = time.time()
        import asyncio

        async def _run() -> str:
            box = McpToolbox(url, timeout=float(mcp_cfg.get("timeoutSec") or 60))
            async with box:
                return await box.call(tool, args)

        result = asyncio.run(_run())
        self.gate.record(ctx, tool, args, ok=True, ms=int((time.time() - started) * 1000),
                         result_len=len(result))
        return result

    # ── 自助申请 / 审批 ──────────────────────────────────────
    def _available_patterns(self, cfg) -> list[str]:
        """能对外申请的能力（principal / public 域），给提示文案用。"""
        seen: list[str] = []
        for m in cfg.tools_meta:
            if m.scope in ("principal", "public") and m.pattern not in seen:
                seen.append(m.pattern)
        return seen

    def _normalize_pattern(self, cfg, text: str) -> tuple[str, str]:
        """把用户敲的能力名归一成 tools_meta 里登记的通配。

        「reminders」→「reminders_*」；owner 域一律拒绝（这条与 gate 的硬边界同源）。
        返回 (pattern, err)；err 非空表示不可申请，err 里就是要发给用户的话。
        """
        text = text.strip().lower()
        for candidate in (text, text + "_*", text + "*"):
            meta = cfg.meta(candidate)
            if meta is not None:
                if meta.scope == "owner":
                    return "", "该能力使用主人账号的数据，不对外授权。"
                return candidate, ""
        avail = "，".join(self._available_patterns(cfg)) or "（无）"
        return "", f"没有「{text}」这个能力。可申请：{avail}"

    @staticmethod
    def _parse_ttl(text: str, max_hours: float) -> tuple[float | None, str]:
        """[24h|7d|perm|小时数]。缺省 24 小时；perm/永久 = 不过期（仅 owner 直接 /grant 可用）。"""
        text = (text or "").strip().lower()
        if not text:
            return 24 * 3600, ""
        if text in ("perm", "forever", "永久", "0"):
            return None, ""
        unit = text[-1]
        try:
            n = float(text.rstrip("hd天小时"))
        except ValueError:
            return 0, f"时长写法不对：{text}（例子：24h / 7d / perm）"
        hours = n * 24 if unit == "d" else n
        if hours <= 0:
            return 0, f"时长写法不对：{text}"
        if hours > max_hours:
            return 0, f"最长 {max_hours:g} 小时（约 {max_hours / 24:.0f} 天），更久用 perm。"
        return hours * 3600, ""

    def _request(self, ctx: RequestContext, parts: list[str], send) -> None:
        """/request <能力> [理由] —— 自助申请，等 owner 回 yes。"""
        cfg = self.rbac()
        if not cfg.requests_enabled:
            send("暂未开放权限申请。")
            return
        if len(parts) < 2:
            avail = "，".join(self._available_patterns(cfg)) or "（无）"
            send(f"用法：/request <能力> [理由]\n可申请：{avail}\n例如：/request reminders 想设个喝水提醒")
            return
        pattern, err = self._normalize_pattern(cfg, parts[1])
        if err:
            send(err)
            return
        reason = " ".join(parts[2:])[:200]
        ch, pid = ctx.principal.channel, ctx.principal.id
        # 申请理由只是给人看的转义文本：不解析、不执行，入库时截断
        if any(g["pattern"] == pattern for g in self.authz.active_grants(ch, pid)):
            send("你已经有这个能力了，无需申请。")
            return
        used = self.authz.count_requests_since(ch, pid, time.time() - 86400)
        if used >= cfg.requests_per_day:
            send(f"最近 24 小时已提交 {used} 条申请（上限 {cfg.requests_per_day}），明天再试。")
            return
        if self.authz.count_pending_requests(ch, pid) >= cfg.requests_max_pending:
            send("你还有待审的申请，等主人处理完再提新的。")
            return
        rid = self.authz.create_request(channel=ch, principal=pid, pattern=pattern,
                                       reason=reason, ttl_seconds=cfg.requests_ttl_seconds)
        self.audit.decision(kind="request_created", channel=ch, principal=pid,
                            request_id=rid, pattern=pattern)
        hours = round(cfg.requests_ttl_seconds / 3600)
        send(f"已提交 #{rid}，等主人审批（默认开通 {hours} 小时；申请本身 {hours} 小时内有效）。")

    def _decide_request(self, ctx: RequestContext, cid: str, send, *, approve: bool) -> bool:
        """owner 用 yes/no <申请码> 审批。返回 False 表示这不是一条待处理申请。"""
        if not ctx.policy.can_admin:
            return False
        req = self.authz.get_request(cid)
        if not req:
            return False
        if req["status"] != "pending":
            send(f"这条申请已处理过（{req['status']}），不重复操作。")
            return True
        if not approve:
            if not self.authz.take_request(cid, status="denied"):
                send("这条申请刚被处理过，不重复操作。")
                return True
            self.audit.decision(kind="request_denied", channel=ctx.principal.channel,
                                principal=ctx.principal.id, request_id=cid)
            send(f"已拒绝 #{cid}。")
            return True
        cfg = self.rbac()
        if not self.authz.take_request(cid, status="approved"):
            send("这条申请刚被处理过，不重复操作。")
            return True
        self.authz.grant(channel=req["channel"], principal=req["principal"], pattern=req["pattern"],
                         granted_by=f"{ctx.principal.channel}:{ctx.principal.id}",
                         ttl_seconds=cfg.requests_ttl_seconds)
        # 状态机（方案 §4）：批准即从 guest 升到 member —— member 的基线限额
        # 才够用（guest 单条消息只许 1 次工具调用，设提醒会凑不够）
        if "member" in cfg.roles:
            ident = self.identities.get(req["channel"], req["principal"])
            if ident and ident["role"] == "guest":
                self.identities.set_role(req["channel"], req["principal"], "member")
        self.audit.decision(kind="request_approved", channel=ctx.principal.channel,
                            principal=ctx.principal.id, request_id=cid,
                            target=f"{req['channel']}:{req['principal']}", pattern=req["pattern"],
                            ttl_hours=round(cfg.requests_ttl_seconds / 3600))
        hours = round(cfg.requests_ttl_seconds / 3600)
        send(f"已批准 #{cid}：{req['channel']}:{req['principal']} 获得 {req['pattern']}，{hours} 小时后失效。")
        return True

    def _describe_target(self, cfg, channel: str, pid: str) -> str:
        ident = self.identities.get(channel, pid)
        grants = self.authz.active_grants(channel, pid)
        banned, why = self.authz.is_banned(channel, pid)
        role = ident["role"] if ident else cfg.default_role
        eff = cfg.effective(role, f"{channel}:{pid}",
                            extra_allow=tuple(g["pattern"] for g in grants))
        lines = [
            f"{channel}:{pid}" + (f"（{ident['nick']}）" if ident and ident["nick"] else ""),
            f"角色：{eff.role}（来源 {eff.source}）",
            f"工具通配：{list(eff.tools) or '（无）'}",
            f"本地工具：{list(eff.local_tools) or '（无）'}",
            f"限额：{eff.msgs_per_hour} 条/小时，单条最多 {eff.max_tool_calls} 次工具"
            + (f"，每日 token {eff.tokens_per_day:,}" if eff.tokens_per_day else ""),
        ]
        for g in grants:
            left = "永久" if not g["expires_at"] else f"剩 {max(0, int(g['expires_at'] - time.time())) // 3600} 小时"
            lines.append(f"临时授权：{g['pattern']}（{left}）")
        if eff.expired:
            lines.append("（按人覆盖已过期，按角色基线执行）")
        if banned:
            lines.append(f"⛔ 已封禁（{why}）")
        if not ident:
            lines.append("（从未出现过）")
        return "\n".join(lines)

    @staticmethod
    def _render_audit(rows: list[dict]) -> list[str]:
        lines = []
        for r in rows:
            ts = str(r.get("at", ""))[11:]
            kind = r.get("kind")
            if kind == "tool":
                lines.append(f"{ts} {r.get('role')} {r.get('tool')} → {r.get('action')}"
                             f"{' ⛔' if r.get('action') == 'deny' else ''}")
            elif kind == "message":
                lines.append(f"{ts} {r.get('role')} 消息 {r.get('text_len')}字→{r.get('reply_len')}字 {r.get('ms')}ms")
            else:
                lines.append(f"{ts} {kind} {r.get('target') or r.get('request_id') or r.get('reason') or ''}")
        return lines

    # ── 小工具 ──────────────────────────────────────────────
    def _require_admin(self, ctx: RequestContext, send: Callable[[str], bool]) -> bool:
        if ctx.policy.can_admin:
            return True
        self.audit.decision(kind="admin_denied", channel=ctx.principal.channel,
                            principal=ctx.principal.id, role=ctx.role)
        send("这是管理员命令，你的角色没有权限。")
        return False

    @staticmethod
    def _split_target(token: str, ctx: RequestContext) -> tuple[str, str]:
        """支持 ``qq:abc`` / ``feishu:ou_x`` / 裸 id（默认当前通道）。"""
        if ":" in token:
            channel, _, ident = token.partition(":")
            return channel, ident
        return ctx.principal.channel, token
