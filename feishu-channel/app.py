"""
飞书聊天机器人（Python 版）—— 消息驱动的 agent

    你在飞书聊天框发消息
         │  飞书长连接（WebSocket，免公网 IP）
         ▼
    lark.ws.Client  （飞书官方 Python SDK 1.7.5）
         │  事件 im.message.receive_v1
         ▼
    create_brain() → AcpBrain  （brains/；brain=llm 已于 2026-11-18 废弃）
         │  LLM 循环 + 工具调用
         ▼
    agentgateway :3000/mcp  （103 个工具：邮件 / Notion / 飞书 / videonote / pdd / obsidian …）
         │
         ▼
    回复飞书

启动：
    python bot.py            正常启动（阻塞，Ctrl+C 退出）
    python bot.py --probe    只测长连接能力，10 秒后退出（排查配置用）
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    CreateMessageRequest,
    CreateMessageRequestBody,
    ReplyMessageRequest,
    ReplyMessageRequestBody,
)

# 必须在创建 ws.Client 之前打补丁：修掉「每 40 秒被自己掐断」的问题
from feishu_bot.utils import ws_patch  # noqa: F401  （import 即生效）

# botcore 是两个机器人共享的库（身份/权限/审计/大脑），不在本项目包内，
# 所以要把 agents/ 目录放进 sys.path。QQ 机器人做同样的事。
_AGENTS_DIR = Path(__file__).resolve().parents[2]
if str(_AGENTS_DIR) not in sys.path:
    sys.path.insert(0, str(_AGENTS_DIR))

from botcore.paths import configure  # noqa: E402
from botcore.pipeline import Pipeline  # noqa: E402
from botcore.schemas import BrainMode, InboundMessage  # noqa: E402
from botcore.text import clean_reply  # noqa: E402

from feishu_bot.configs.settings import OUTBOX_PATH, PID_PATH, STATE_PATH, bot_paths, load_config
from feishu_bot.services.durability import DurableInbox, extract_plain, fetch_recent
from feishu_bot.services.outbox import Outbox, run_worker as run_outbox_worker

# ── PID 文件：进程归属的唯一可信来源 ──────────────────────────
# 为什么需要：以前 start.cmd / stop.cmd / status.cmd 都靠「命令行里有没有
# feishu-bot-py\bot.py」来认进程。目录一改名、或路径写法一变，正则就失配
# → 出现「停不掉，以为没在跑，又启动第二个」→ 飞书把同一条消息推给两个连接，
# 用户收到重复回复。改成启动时写 .bot.pid，工具只认这个文件（外加命令行兜底）。
PID_FILE = PID_PATH


def write_pid_file() -> None:
    try:
        PID_FILE.write_text(str(__import__("os").getpid()), encoding="utf-8")
    except OSError:
        pass


def remove_pid_file() -> None:
    """只删自己的 PID 文件，避免误删后启动的实例写的文件。"""
    try:
        import os

        if PID_FILE.exists() and PID_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
            PID_FILE.unlink()
    except OSError:
        pass


#: True = 本次是用 flock 锁跑起来的（退出时**不能删** PID 文件，见 _cleanup_pid_on_exit）
_LOCK_MODE = False


def _cleanup_pid_on_exit() -> None:
    if _LOCK_MODE:
        # flock 认的是「文件 inode」：进程一死内核自动解锁，文件本身要留着。
        # 在这里删掉反而会开一个窗口 —— 下一个实例 open/create 到新 inode，
        # 两个实例各自持锁，双连接 → 同一条飞书消息回两遍。
        return
    remove_pid_file()


import atexit  # noqa: E402

atexit.register(_cleanup_pid_on_exit)

# Windows 控制台默认 cp936，中文/emoji 输出会抛 UnicodeEncodeError 把进程弄挂
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        pass

cfg = load_config()
PROBE = "--probe" in sys.argv
allowed = set(cfg.get("allowedOpenIds") or [])

# 持久化收件箱状态：去重记录 + 每个会话的补拉水位线
inbox = DurableInbox(STATE_PATH)

# 持久化出站队列：发不出去的回复存这里，后台重试
outbox = Outbox(OUTBOX_PATH)

# ── 大脑选择 ────────────────────────────────────────────────
# brain = "acp" → 交给 DSH（不需要 LLM key，推荐）
# brain = "llm" → 机器人自己调大模型 API（需要 LLM_API_KEY 且要有额度）
BRAIN: BrainMode = BrainMode.from_config(cfg.get("brain"))


def ws_stalled(down_since: float, now: float, stall_sec: float) -> bool:
    """长连接断了超过阈值没恢复 → 该退场重启了。

    抽成纯函数是为了能单测（watchdog 本身是线程里的闭包，不好测）。
    """
    if stall_sec <= 0 or down_since <= 0:
        return False
    return (now - down_since) > stall_sec


def log(*args: Any) -> None:
    print(f"[bot {time.strftime('%H:%M:%S')}]", *args, flush=True)


# ── 飞书客户端（主动发消息用） ───────────────────────────────
client = (
    lark.Client.builder()
    .app_id(cfg["appId"])
    .app_secret(cfg["appSecret"])
    .domain(cfg.get("domain") or "https://open.feishu.cn")
    .log_level(lark.LogLevel.WARNING)
    # 默认 30s 太长：网络抖一下，一轮补拉（2 个会话串行）就能拖到 60s，
    # 消息全堵在飞书那边。10s 失败得快，下一轮马上重试。
    .timeout(float(cfg.get("httpTimeoutSec") or 10))
    .build()
)

# ── 权限层的路径（飞书自己的状态目录） ──────────────────────
# 必须在 Pipeline 之前配置：身份表 / 待确认 / 审计 / 用量都从 BotPaths 取。
configure(bot_paths())

# ── 权限层 + 大脑（流水线持有两者） ──────────────────────────
# 为什么大脑不再直接 create_brain：权限门（gate）必须注入大脑，
# 否则「按角色过滤工具」和「写操作二次确认」都不会发生。
# 构造顺序：流水线先建好 身份/审计/限额/确认/门，再造大脑并注入。
pipeline = Pipeline(cfg, log=log)
brain = pipeline.brain

if pipeline.rbac().warnings:
    for _w in pipeline.rbac().warnings:
        log(f"  ⚠️ 权限策略：{_w}")
log(f"权限层就绪：策略来源 {pipeline.rbac().source} · 角色 {list(pipeline.rbac().roles)} · "
    f"默认角色 {pipeline.rbac().default_role}")

def _msg_body(text: str):
    return (
        CreateMessageRequestBody.builder()
        .content(json.dumps({"text": text}, ensure_ascii=False))
        .msg_type("text")
        .build()
    )


def _send_now(chat_id: str, text: str, reply_to: str | None = None) -> bool:
    """
    真正执行发送，返回是否成功。

    优先「回复某条消息」（飞书里会显示成引用），失败退化成普通发送。
    """
    if reply_to:
        try:
            req = (
                ReplyMessageRequest.builder()
                .message_id(reply_to)
                .request_body(
                    ReplyMessageRequestBody.builder()
                    .content(json.dumps({"text": text}, ensure_ascii=False))
                    .msg_type("text")
                    .build()
                )
                .build()
            )
            resp = client.im.v1.message.reply(req)
            if resp.success():
                log(f"  已回复（{len(text)} 字）")
                return True
            log(f"  回复失败（{resp.code} {resp.msg}），改用普通发送")
        except Exception as exc:  # noqa: BLE001
            log(f"  回复异常（{type(exc).__name__}: {exc}），改用普通发送")

    try:
        req = (
            CreateMessageRequest.builder()
            .receive_id_type("chat_id")
            .request_body(
                CreateMessageRequestBody.builder()
                .receive_id(chat_id)
                .msg_type("text")
                .content(json.dumps({"text": text}, ensure_ascii=False))
                .build()
            )
            .build()
        )
        resp = client.im.v1.message.create(req)
        if resp.success():
            log(f"  已发送（{len(text)} 字）")
            return True
        log(f"  发送失败：{resp.code} {resp.msg}")
        return False
    except Exception as exc:  # noqa: BLE001
        log(f"  发送异常：{type(exc).__name__}: {exc}")
        return False


def send_text(chat_id: str, text: str, reply_to: str | None = None) -> bool:
    """
    发文本，发不出去就入队重试（出站不丢）。

    入站有补拉兜底，出站靠这个队列兜底 —— 两边都补齐才算闭环。
    """
    if _send_now(chat_id, text, reply_to):
        return True
    item_id = outbox.add(chat_id, text, reply_to)
    log(f"  发送失败，已入队稍后重试（队列项 {item_id}，当前队列 {outbox.size()} 条）")
    return False


def extract_text(content: str | None) -> str:
    """飞书 content 是 JSON 字符串，如 {"text":"你好"}"""
    if not content:
        return ""
    try:
        obj = json.loads(content)
    except json.JSONDecodeError:
        return content
    if isinstance(obj, dict):
        return str(obj.get("text") or "").strip()
    return str(obj)


# ── 消息处理（推送和补拉共用这一条路径） ────────────────────
def process_message(
    chat_id: str,
    chat_type: str,
    sender_id: str,
    message_id: str,
    text: str,
    content_raw: str = "",
    create_time_ms: int | None = None,
    source: str = "push",
) -> None:
    """处理一条用户消息。推送和补拉都走这里，"去重"保证只执行一次。"""
    # 2026-11-13：原来这里一次 mark() 就把「已处理」和「水位线」一起推进了 ——
    # 等于「收到 = 处理完」。处理中崩溃/超时的那条消息会被补拉当成已处理跳过，
    # 水位线也已经越过它 → 永久丢失。现在分三态：begin/finish/fail。
    if not inbox.begin(message_id, chat_id, create_time_ms):
        log(f"  跳过（已处理/处理中/重试超限） {message_id[:24]}（{source}）")
        return

    log(f"收到 {chat_type} 消息 [{source}] | from={sender_id[:22]} | {text[:60]!r}")

    if not text:
        inbox.finish(message_id, chat_id, create_time_ms)   # 明确不处理，但算「处理完」
        send_text(chat_id, "我暂时只认文字消息。", message_id)
        return
    # 群里只认 @机器人（补拉时没有 mentioned 标记，用内容里的 <at 判断）
    if chat_type == "group" and "_user_" not in (content_raw or "") and "<at" not in (content_raw or ""):
        log("  忽略：群聊未 @ 机器人")
        inbox.finish(message_id, chat_id, create_time_ms)   # 同上：别让它一直重做
        return

    msg = InboundMessage(
        chat_id=chat_id,
        chat_type=chat_type,
        sender_id=sender_id,
        message_id=message_id,
        text=text,
        content_raw=content_raw,
        create_time_ms=create_time_ms,
        source=source,
        channel="feishu",
    )

    def worker():
        # 白名单/角色/限额/命令/确认 全部在流水线里判——
        # 这是唯一入口，加 QQ 通道时不再复制一份判断逻辑。
        try:
            pipeline.handle(msg, send=lambda body: send_text(chat_id, clean_reply(body) or "（空回复）", message_id))
        except Exception as exc:  # noqa: BLE001
            # 意外崩了（线程被杀、内存错误…）：留在 pending 里，下一轮补拉会重做。
            # 宁可重复一次，也不要静默丢掉用户消息。
            inbox.fail(message_id)
            log(f"  处理异常，保留待重试：{type(exc).__name__}: {exc}")
            raise
        else:
            # 流水线内部已经把异常变成给用户看的提示并发出去了 → 这条算处理完
            inbox.finish(message_id, chat_id, create_time_ms)

    # 放独立线程，避免阻塞 SDK 回调线程 / 补拉线程
    threading.Thread(target=worker, daemon=True).start()


# ── 事件：收到消息（实时推送） ──────────────────────────────
def on_message(data) -> None:
    """官方 SDK 回调（跑在 SDK 自己的线程里，别阻塞太久）"""
    try:
        event = data.event
        msg = event.message
        sender = event.sender

        sender_id = ""
        if sender and sender.sender_id:
            sender_id = sender.sender_id.open_id or sender.sender_id.user_id or ""

        inbox.add_chat(msg.chat_id)      # 记下这个会话，补拉时要用
        process_message(
            chat_id=msg.chat_id,
            chat_type=msg.chat_type,
            sender_id=sender_id,
            message_id=msg.message_id,
            text=extract_text(msg.content),
            content_raw=msg.content or "",
            source="push",
        )
    except Exception as exc:  # noqa: BLE001
        log(f"事件处理异常：{type(exc).__name__}: {exc}")


# ── 补拉：把断线期间漏掉的消息捞回来 ────────────────────────
def catch_up_once(chat_id: str) -> int:
    """拉一次某会话的新消息，返回新处理的条数。

    拉取失败会往上抛（不再吞成「没新消息」）—— 循环要靠它决定退避。
    """
    since = inbox.since(chat_id)
    items = fetch_recent(client, chat_id, since, page_size=20, strict=True)
    n = 0
    for it in items:
        sender_type = extract_plain(it, "sender", "sender_type")
        if sender_type == "app":          # 机器人自己发的，跳过
            continue
        mid = extract_plain(it, "message_id")
        if not mid or inbox.is_processed(mid):
            continue
        chat_type = extract_plain(it, "chat_type", default="p2p") or "p2p"
        # 注意：消息列表接口返回的是 sender.id + sender.id_type，
        # 跟推送事件的 sender.sender_id.open_id 结构不同（踩过这个坑）
        sid = extract_plain(it, "sender", "id") or ""
        id_type = extract_plain(it, "sender", "id_type") or ""
        if not sid:
            sid = extract_plain(it, "sender", "sender_id", "open_id") or ""
        if id_type == "user_id":
            # 白名单里存的是 open_id，这里只能尽力而为（正常情况 id_type 就是 open_id）
            pass
        body = extract_plain(it, "body", "content") or ""
        try:
            ct = int(extract_plain(it, "create_time", default=0) or 0)
        except (TypeError, ValueError):
            ct = 0
        text = extract_text(body)
        if not text:
            continue
        n += 1
        process_message(
            chat_id=chat_id,
            chat_type=chat_type,
            sender_id=sid,
            message_id=mid,
            text=text,
            content_raw=body,
            create_time_ms=ct or None,
            source="catchup",
        )
    return n


def catchup_loop(interval_sec: int = 0) -> None:
    """定期对每个会话补拉一次。这是「消息不丢」的最终保证。

    2026-11-13 调快：原来固定 60 秒一轮，而长连接每天断 82 次（每次空窗几秒到几十秒），
    断线窗口里的消息只能等下一轮补拉 —— 体感就是「机器人不回，堵住了」。
    周期由 config.json 的 catchupIntervalSec 决定（默认 20 秒）；拉取失败（网络抖）
    就 catchupBackoffSec（默认 5 秒）后立刻再试，不等满一轮。

    ⚠️ 这个线程是**唯一的入站兜底**，它死了消息就真丢了 —— 所以整个循环体包在
    try/except 里，任何意外都只记日志、绝不让线程退出。
    """
    interval_sec = int(interval_sec or cfg.get("catchupIntervalSec") or 15)
    backoff_sec = int(cfg.get("catchupBackoffSec") or 5)
    time.sleep(3)      # 等长连接先起来

    # 启动时先立刻补一次：把机器人停机期间进来的消息捞回来
    try:
        early = 0
        for chat_id in inbox.chats():
            early += catch_up_once(chat_id)
        if early:
            log(f"启动补拉：找回 {early} 条停机期间的消息")
        else:
            log(f"启动补拉完成（检查了 {len(inbox.chats())} 个会话，无遗漏）")
    except Exception as exc:  # noqa: BLE001
        log(f"启动补拉出错：{type(exc).__name__}: {exc}")

    fails = 0
    cycles = 0
    recovered = 0
    while True:
        try:
            cycles += 1
            total = 0
            failed = 0
            for chat_id in list(inbox.chats()):
                try:
                    total += catch_up_once(chat_id)
                except Exception as exc:  # noqa: BLE001
                    # 一个会话失败不能拖住其它会话
                    failed += 1
                    log(f"  补拉 {chat_id[:14]} 失败：{type(exc).__name__}: {str(exc)[:120]}")
            if total:
                recovered += total
                log(f"补拉：找回 {total} 条漏掉的消息")
            if cycles % 20 == 0:
                # 低频心跳：让人能看出「补拉还在跑、恢复了多少」，而不是只能靠猜
                log(f"补拉心跳：{cycles} 轮，累计恢复 {recovered} 条，连续失败 {fails} 次")
            if failed:
                fails += 1
                if fails % 10 == 1:
                    log(f"⚠️ 补拉连续失败 {fails} 次（网络在抖？），消息会延后到达")
                time.sleep(backoff_sec)      # 失败就快回来重试，别等满一轮
                continue
            fails = 0
            time.sleep(interval_sec)
        except Exception as exc:  # noqa: BLE001
            # 兜底线程绝不能死：死了消息就真丢了。睡一下继续。
            log(f"补拉循环异常（已忽略，继续跑）：{type(exc).__name__}: {exc}")
            time.sleep(backoff_sec)


event_handler = (
    lark.EventDispatcherHandler.builder("", "")
    .register_p2_im_message_receive_v1(on_message)
    .build()
)


def _take_single_instance_lock() -> bool:
    """抢单实例锁。True = 可以继续启动；False = 已有实例在跑，调用方该退出。

    为什么不再是 ``kill -0 $(cat .bot.pid)``：2026-11-08 机器重启后 PID 478 被内核
    复用成了 WallpaperVideoExtension，启动脚本据此认定「机器人已在运行」并 exit 0，
    launchd 见退出码 0 不再拉 → 服务静默停摆 4 小时。锁跟进程存活绑定，pid 会不会
    被复用与它无关。Windows 没有 fcntl，拿不到就退回老的写文件方式。
    """
    global _LOCK_MODE
    try:
        from botcore import instance
    except Exception:  # noqa: BLE001  （ImportError：Windows / 没装 botcore）
        write_pid_file()
        return True
    if instance.acquire(PID_FILE) is None:
        log(f"✗ 已有机器人在运行（锁被 PID {instance.holder_pid(PID_FILE)} 持有），本次退出。")
        return False
    _LOCK_MODE = True
    return True


def main() -> int:
    # 正式运行才占「运行中」状态；--probe 只是探测长连接，10 秒就走
    if not PROBE and not _take_single_instance_lock():
        return 0
    log("飞书机器人（Python）启动")
    log(f"  appId: {cfg['appId']}")
    _rbac = pipeline.rbac()
    log(f"  权限: 策略 {_rbac.source} · 默认角色 {_rbac.default_role} · "
        f"角色 {list(_rbac.roles)} · 引导 owner {len(pipeline.bootstrap_owners)} 人")
    log(f"  大脑: {BRAIN.value.upper()}  " + ("（交给 DSH，不需要 LLM key）" if BRAIN is BrainMode.ACP else "（自己调大模型 API）"))
    mcp_cfg = cfg.get("mcp", {})
    log(f"  MCP: {mcp_cfg.get('url') if mcp_cfg.get('enabled') else '(未启用)'}")

    ws = lark.ws.Client(
        cfg["appId"],
        cfg["appSecret"],
        event_handler=event_handler,
        log_level=lark.LogLevel.INFO,
    )

    # ── 长连接自愈：把「断了多久才能恢复」从分钟级压到秒级 ──────────
    # SDK 默认 _reconnect_interval=120（重连失败后要等 2 分钟才再试），
    # 实测 2026-11-13 08:53 断线后直到 09:10 才恢复（17 分钟）——
    # 网络抖一下，机器人就等于下线十几分钟，用户那边全堵着。
    _reconnect_interval = int(cfg.get("wsReconnectIntervalSec") or 30)
    try:
        ws._reconnect_interval = _reconnect_interval
    except Exception:  # noqa: BLE001
        pass

    # on_reconnecting / on_reconnected 是 SDK 自带的观察钩子（默认空实现）
    _ws_state = {"down_since": 0.0, "last_ok": time.time(), "restarts": 0}

    def _ws_down():
        _ws_state["down_since"] = time.time()
        log(f"⚠️ 长连接断了，SDK 开始重连（重试间隔 {_reconnect_interval}s）")

    def _ws_up():
        _ws_state["down_since"] = 0.0
        _ws_state["last_ok"] = time.time()
        log("✓ 长连接已恢复")

    ws.on_reconnecting = _ws_down
    ws.on_reconnected = _ws_up

    def keep_awake():
        """机器人跑着的时候别让 Mac 闲置睡眠。

        2026-11-13 查到的真正「消息堵塞」根因：这台机器 `pmset sleep 1`
        —— 闲置 1 分钟就睡。进程一睡就被挂起，飞书那边推不进来，
        消息全堆在服务端等你合盖/唤醒（实测断了 17 分钟、4 分钟各一次，
        窗口内连补拉心跳都没有 = 进程被冻结，不是网络慢）。
        `caffeinate -i -w <pid>` 只挡「闲置睡眠」，不挡合盖睡眠，
        且我们退出时它自动结束。想关掉就把 config.json 的 preventSleep 设 false。
        """
        if not cfg.get("preventSleep"):
            return
        if sys.platform != "darwin":
            return
        try:
            # -i 阻止闲置睡眠；-w 绑到本进程，进程没了它自己退
            proc = subprocess.Popen(
                ["caffeinate", "-i", "-w", str(os.getpid())],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            log(f"✓ 已阻止闲置睡眠（caffeinate pid={proc.pid}）；合盖仍会睡")
        except Exception as exc:  # noqa: BLE001
            log(f"  阻止睡眠失败（忽略）：{type(exc).__name__}: {exc}")

    def watchdog():
        """长连接卡住太久 → 自己退场，让 launchd 拉起一个干净的。

        SDK 的重连是「有限次尝试 + 每次间隔 120s」，网络一直不好时会试到放弃，
        那之后长连接就再也不会回来了（进程活着、但机器人等于下线）。
        所以这里自己兜底：断超过阈值就退出（非 0 退出码 → launchd 的
        KeepAlive{SuccessfulExit:false} 会拉起新的），最多几十秒就能恢复。
        """
        stall = int(cfg.get("wsStallRestartSec") or 90)
        if stall <= 0:
            return
        while True:
            time.sleep(10)
            down_since = _ws_state["down_since"]
            if ws_stalled(down_since, time.time(), stall):
                log(f"🚨 长连接断了超过 {stall}s 还没恢复 —— 退出进程让 launchd 重启"
                    f"（第 {_ws_state['restarts'] + 1} 次）")
                os._exit(3)      # 非 0 退出码 → launchd 会重新拉起

    if PROBE:
        log("探测模式：尝试建立长连接，10 秒后退出")
        box: dict[str, Any] = {}

        def run_ws():
            try:
                ws.start()  # 阻塞；内部自动重连
            except Exception as exc:  # noqa: BLE001
                box["error"] = exc

        t = threading.Thread(target=run_ws, daemon=True)
        t.start()
        time.sleep(10)
        if t.is_alive():
            log("✓ 长连接仍在运行 —— 握手成功，飞书后台配置可用")
            return 0
        err = box.get("error")
        log(f"✗ 长连接未建立：{type(err).__name__ if err else '未知'}: {err}")
        return 1

    log(f"✓ 建立长连接中，等待消息… Ctrl+C 退出"
        f"（重连间隔 {_reconnect_interval}s，看门狗 {int(cfg.get('wsStallRestartSec') or 90)}s）")

    # 预置已知会话（配置文件里的 chats），这样启动补拉时就知道该查哪些会话
    for cid in cfg.get("chats") or []:
        inbox.add_chat(cid)

    # 防睡眠：这台机器 sleep=1 分钟，不挡住的话机器人会被冻住
    keep_awake()

    # 看门狗：长连接卡死时自己退场（见 watchdog 内的说明）
    threading.Thread(target=watchdog, daemon=True, name="ws-watchdog").start()

    # 启动补拉线程：每 60 秒把漏掉的消息捞回来（消息不丢的兜底）
    threading.Thread(target=catchup_loop, daemon=True).start()
    log(f"✓ 补拉线程已启动（启动先补一次，之后每 {int(cfg.get('catchupIntervalSec') or 15)} 秒对齐，"
        f"失败 {int(cfg.get('catchupBackoffSec') or 5)} 秒后重试）")

    # 启动出站重试线程：发不出去的回复会在这里被反复重试
    threading.Thread(
        target=run_outbox_worker,
        args=(outbox, lambda item: _send_now(item["chat_id"], item["text"], item.get("reply_to")), log),
        daemon=True,
    ).start()
    log(f"✓ 出站重试线程已启动（每 30 秒重试，当前积压 {outbox.size()} 条）")

    ws.start()  # 阻塞
    return 0


if __name__ == "__main__":
    sys.exit(main())
