"""Runs one command in its own process group; output goes to files, only the tail is read.

With a status file, the job also leaves its own durable trace (see STATUS_WRAPPER) and holds an
`flock` on that file for as long as any process of the job is alive. That is what lets a restarted
service tell "finished", "still running" and "died" apart without trusting a pid.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import os
import signal
import subprocess
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

from .output import tail_file


@dataclass(frozen=True)
class ExecSpec:
    command: str
    env: dict[str, str] | None = None
    cwd: str | None = None
    timeout_seconds: float | None = None


@dataclass(frozen=True)
class ExecResult:
    status: str  # succeeded | failed | timed_out
    exit_code: int | None
    duration_ms: int
    pid: int | None
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    reason: str | None = None

    @property
    def success(self) -> bool:
        return self.status == "succeeded"


# Runs inside the `/bin/sh` we spawn anyway (no extra interpreter): $1 is the command, $2 the
# status file. `start <local time with offset> <pgid>` is written before the command runs and
# `exit <code>` after it. The command runs in a subshell so its own `exit` can't skip the exit line.
# The shell's $$ is the job's process group id (the job runs in its own session).
STATUS_WRAPPER = """st=$2
printf 'start %s %s\\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$$" >>"$st"
(c=$1; st=; set --; eval "$c")
rc=$?
printf 'exit %s\\n' "$rc" >>"$st"
exit "$rc"
"""


def kill_group(pgid: int) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, signal.SIGKILL)


def _lock_status_file(path: Path) -> int:
    """Create the status file and take its lock; the returned fd is handed to the job."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    fcntl.flock(fd, fcntl.LOCK_EX)  # a fresh per-attempt file: never contended
    return fd


async def _wait_in_thread(proc: subprocess.Popen) -> int:
    """Await the child's exit without asyncio's subprocess transport.

    asyncio kills a child when its transport is closed or garbage-collected; a job left running on
    shutdown (to be adopted after restart) must not be killed by that. A daemon thread waiting on
    the Popen does not block interpreter exit and never signals the child.
    """
    loop = asyncio.get_running_loop()
    done: asyncio.Future[int] = loop.create_future()

    def wait() -> None:
        rc = proc.wait()
        with contextlib.suppress(RuntimeError):  # loop already closed: nobody is waiting
            loop.call_soon_threadsafe(lambda: done.done() or done.set_result(rc))

    threading.Thread(target=wait, name=f"wait-{proc.pid}", daemon=True).start()
    return await done


async def execute(
    spec: ExecSpec,
    *,
    stdout_path: Path,
    stderr_path: Path,
    output_limit: int,
    status_path: Path | None = None,
    on_start: Callable[[int], Awaitable[None]] | None = None,
    kill_on_cancel: Callable[[], bool] = lambda: True,
) -> ExecResult:
    """Run `spec.command` via /bin/sh -c, writing output to the given files (created/truncated).

    With `status_path`, the job's shell appends `start ...`/`exit ...` lines to it and the job's
    process tree holds an flock on it while alive. The files are left in place for the caller.

    Cancellation kills the process group and re-raises, unless `kill_on_cancel()` returns False
    (graceful shutdown: the job is left running, to be adopted by the next start).
    """
    if status_path is None:
        argv = ["/bin/sh", "-c", spec.command]
    else:
        argv = ["/bin/sh", "-c", STATUS_WRAPPER, "sh", spec.command, str(status_path)]
    t0 = time.monotonic()

    def elapsed_ms() -> int:
        return int((time.monotonic() - t0) * 1000)

    def result(status: str, exit_code: int | None, pid: int | None, reason: str | None):
        out, err = tail_file(stdout_path, output_limit), tail_file(stderr_path, output_limit)
        return ExecResult(
            status=status,
            exit_code=exit_code,
            duration_ms=elapsed_ms(),
            pid=pid,
            stdout=out.text,
            stderr=err.text,
            stdout_truncated=out.truncated,
            stderr_truncated=err.truncated,
            reason=reason,
        )

    lock_fd = _lock_status_file(status_path) if status_path is not None else None
    try:
        with stdout_path.open("wb") as out_f, stderr_path.open("wb") as err_f:
            proc = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=out_f,
                stderr=err_f,
                cwd=spec.cwd,
                env={**os.environ, **(spec.env or {})},
                start_new_session=True,  # own process group: timeout/cancel kills descendants
                pass_fds=(lock_fd,) if lock_fd is not None else (),  # the job inherits the lock
            )
    except OSError as exc:
        return result("failed", None, None, f"spawn failed: {exc}")
    finally:
        if lock_fd is not None:
            os.close(lock_fd)  # the job's copy keeps the lock held; ours must not

    exited = asyncio.ensure_future(_wait_in_thread(proc))
    timed_out = False
    try:
        if on_start is not None:
            await on_start(proc.pid)
        try:
            async with asyncio.timeout(spec.timeout_seconds):
                rc = await asyncio.shield(exited)
        except TimeoutError:
            timed_out = True
            kill_group(proc.pid)  # not reaped yet (the wait hasn't returned): pid still ours
            rc = await exited
    except asyncio.CancelledError:
        if not exited.done() and kill_on_cancel():
            kill_group(proc.pid)
            with contextlib.suppress(BaseException):
                await asyncio.wait_for(asyncio.shield(exited), 5)
        raise
    except BaseException:
        # on_start failed (e.g. DB down): the service is alive, so never leave the job behind.
        if not exited.done():
            kill_group(proc.pid)
            with contextlib.suppress(BaseException):
                await asyncio.wait_for(asyncio.shield(exited), 5)
        raise

    if timed_out:
        return result(
            "timed_out", None, proc.pid, f"timed out after {spec.timeout_seconds}s; group killed"
        )
    if rc == 0:
        return result("succeeded", 0, proc.pid, None)
    if rc < 0:
        return result("failed", None, proc.pid, f"killed by signal {-rc}")
    return result("failed", rc, proc.pid, None)
