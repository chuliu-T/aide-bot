"""单实例锁：用 flock 判断「是否已有机器人在跑」，不再用 ``kill -0`` 猜 PID

为什么必须换掉 kill -0（2026-11-08 线上事故）
────────────────────────────────────────────
机器 10:13:54 重启，``.bot.pid`` 里留着重启前的 478。launchd 按 RunAtLoad 拉起
start.sh，脚本用 ``kill -0 478`` 探活 —— 返回「活着」。可 **478 已经被内核复用**
成了 ``WallpaperVideoExtension``。于是脚本打印「机器人已在运行（PID 478），不重复启动」
并 ``exit 0``；launchd 的 ``KeepAlive.SuccessfulExit = false`` 把 0 当成「正常退出，
不用再拉」，于是：

    作业状态 = not running，last exit code = 0，runs = 1

机器人静默停了 4 小时，没有任何一行错误日志。

PID 会被复用，所以「这个 pid 存在」永远不等于「我的进程还在」。
``flock`` 是内核维护的描述锁：进程一死（崩溃、被 kill、重启）锁自动消失，
不会认错人，也不依赖命令行里有没有项目名 —— 这正是 app.py 注释里说的
「以前靠命令行正则认进程，目录一改名称就失配」的老问题的反面：
锁跟路径无关，跟进程存活有关。

用法
────
    from botcore.instance import acquire, is_running, holder_pid

    fd = acquire(paths.pid)          # 拿到就写 pid 并长期握着 fd
    if fd is None:
        ...已有实例，直接退出...

命令行（给 start.sh / status.sh 用）：

    python -m botcore.instance --probe /path/.bot.pid   # 0=在跑 3=没在跑
"""

from __future__ import annotations

import fcntl
import os
import sys
from pathlib import Path

__all__ = ["acquire", "is_running", "holder_pid", "release"]

#: 持有的 fd 必须活到进程结束：一旦被 GC 关闭，锁就自动释放了
_held: list[int] = []


def _open_for_lock(pid_file: Path, flags: int) -> int:
    return os.open(str(pid_file), flags, 0o644)


def acquire(pid_file: Path | str) -> int | None:
    """抢占单实例锁：成功返回 fd（并把本进程 pid 写进去），已被占用返回 None。

    返回的 fd 会记在模块级 ``_held`` 里，不需要调用方保存 —— 但不能关掉它。
    """
    p = Path(pid_file)
    fd = _open_for_lock(p, os.O_RDWR | os.O_CREAT)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    try:
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode())
    except OSError:  # 只读挂载之类的极端情况：锁拿到了就该继续跑
        pass
    _held.append(fd)
    return fd


def is_running(pid_file: Path | str) -> bool:
    """有没有实例正持有锁。共享锁探一次，能拿到就说明没人排它持有。"""
    p = Path(pid_file)
    if not p.exists():
        return False
    fd = _open_for_lock(p, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except OSError:
        return True
    finally:
        os.close(fd)          # 关闭即释放，探针不留锁
    return False


def holder_pid(pid_file: Path | str) -> int | None:
    """读锁文件里记的 pid（仅用于显示）。别拿它判断进程是否存在 —— 那正是这次的坑。"""
    try:
        text = Path(pid_file).read_text(encoding="utf-8").strip()
    except OSError:
        return None
    digits = "".join(ch for ch in text.splitlines()[0] if ch.isdigit()) if text else ""
    return int(digits) if digits else None


def release(pid_file: Path | str | None = None) -> None:
    """主动释放（测试/子进程用）。正常退出不需要调：进程死了内核自己解。"""
    while _held:
        os.close(_held.pop())


def _cli(argv: list[str]) -> int:
    if "--probe" in argv:
        target = argv[argv.index("--probe") + 1] if len(argv) > argv.index("--probe") + 1 else ""
        if not target:
            print("用法：--probe <pid 文件>")
            return 2
        if is_running(target):
            print(f"running {holder_pid(target) or '?'}")
            return 0
        print(f"not-running {holder_pid(target) or '-'}")   # 文件可能在，但锁没人持有 = 陈旧
        return 3
    print(__doc__)
    return 0


if __name__ == "__main__":
    sys.exit(_cli(sys.argv[1:]))
