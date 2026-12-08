"""Runs one command in its own process group; output goes to files, only the tail is read."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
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


def _kill_group(pid: int) -> None:
    # Only called while our child is still un-reaped, so its pid/pgid cannot have been reused.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, signal.SIGKILL)


async def execute(
    spec: ExecSpec,
    *,
    stdout_path: Path,
    stderr_path: Path,
    output_limit: int,
    on_start: Callable[[int], Awaitable[None]] | None = None,
) -> ExecResult:
    """Run `spec.command` via /bin/sh -c, writing output to the given files (created/truncated).

    The files are left in place for the caller. Cancellation kills the process group and re-raises.
    """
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

    with stdout_path.open("wb") as out_f, stderr_path.open("wb") as err_f:
        try:
            proc = await asyncio.create_subprocess_exec(
                "/bin/sh",
                "-c",
                spec.command,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=out_f,
                stderr=err_f,
                cwd=spec.cwd,
                env={**os.environ, **(spec.env or {})},
                start_new_session=True,  # own process group: timeout/cancel kills descendants
            )
        except OSError as exc:
            return result("failed", None, None, f"spawn failed: {exc}")
    # The child holds its own copies of the file descriptors; ours are closed.

    timed_out = False
    try:
        if on_start is not None:
            await on_start(proc.pid)
        try:
            async with asyncio.timeout(spec.timeout_seconds):
                await proc.wait()
        except TimeoutError:
            timed_out = True
            _kill_group(proc.pid)
            await proc.wait()
    except BaseException:
        # Cancelled (shutdown / schedule deleted) or on_start failed: don't leave our child behind.
        if proc.returncode is None:
            _kill_group(proc.pid)
            with contextlib.suppress(BaseException):
                await asyncio.wait_for(proc.wait(), 5)
        raise

    rc = proc.returncode
    if timed_out:
        return result(
            "timed_out", None, proc.pid, f"timed out after {spec.timeout_seconds}s; group killed"
        )
    if rc == 0:
        return result("succeeded", 0, proc.pid, None)
    if rc is not None and rc < 0:
        return result("failed", None, proc.pid, f"killed by signal {-rc}")
    return result("failed", rc, proc.pid, None)
