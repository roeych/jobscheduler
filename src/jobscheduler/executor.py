"""Runs one command in its own process group and captures bounded output tails."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

DRAIN_GRACE_SECONDS = 2.0
_READ_CHUNK = 65536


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


class TailBuffer:
    """Keeps only the last `limit` bytes written to it."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.truncated = False
        self._buf = bytearray()

    def feed(self, chunk: bytes) -> None:
        self._buf += chunk
        excess = len(self._buf) - self.limit
        if excess > 0:
            del self._buf[:excess]
            self.truncated = True

    def text(self) -> str:
        data = bytes(self._buf)
        if self.truncated:
            # Don't start mid UTF-8 sequence: skip up to 3 continuation bytes.
            i = 0
            while i < min(3, len(data)) and (data[i] & 0xC0) == 0x80:
                i += 1
            data = data[i:]
        return data.decode("utf-8", errors="replace")


async def _pump(stream: asyncio.StreamReader, buf: TailBuffer) -> None:
    while chunk := await stream.read(_READ_CHUNK):
        buf.feed(chunk)


def _kill_group(pid: int) -> None:
    # Only called while our child is still un-reaped, so its pid/pgid cannot have been reused.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, signal.SIGKILL)


async def execute(
    spec: ExecSpec,
    *,
    output_limit: int,
    on_start: Callable[[int], Awaitable[None]] | None = None,
) -> ExecResult:
    """Run `spec.command` via /bin/sh -c. Cancellation kills the process group and re-raises."""
    out, err = TailBuffer(output_limit), TailBuffer(output_limit)
    t0 = time.monotonic()

    def elapsed_ms() -> int:
        return int((time.monotonic() - t0) * 1000)

    try:
        proc = await asyncio.create_subprocess_exec(
            "/bin/sh",
            "-c",
            spec.command,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=spec.cwd,
            env={**os.environ, **(spec.env or {})},
            start_new_session=True,  # own process group, so timeout/cancel kills descendants too
        )
    except OSError as exc:
        return ExecResult(
            status="failed",
            exit_code=None,
            duration_ms=elapsed_ms(),
            pid=None,
            stdout="",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            reason=f"spawn failed: {exc}",
        )

    assert proc.stdout is not None and proc.stderr is not None
    readers = [
        asyncio.create_task(_pump(proc.stdout, out)),
        asyncio.create_task(_pump(proc.stderr, err)),
    ]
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
        for r in readers:
            r.cancel()
        raise

    _, pending = await asyncio.wait(readers, timeout=DRAIN_GRACE_SECONDS)
    for r in pending:
        r.cancel()

    rc = proc.returncode
    reason: str | None = None
    if timed_out:
        status, exit_code = "timed_out", None
        reason = f"timed out after {spec.timeout_seconds}s; process group killed"
    elif rc == 0:
        status, exit_code = "succeeded", 0
    elif rc is not None and rc < 0:
        status, exit_code = "failed", None
        reason = f"killed by signal {-rc}"
    else:
        status, exit_code = "failed", rc
    if pending:
        note = "output pipe held open by a background process; output may be incomplete"
        reason = f"{reason}; {note}" if reason else note

    return ExecResult(
        status=status,
        exit_code=exit_code,
        duration_ms=elapsed_ms(),
        pid=proc.pid,
        stdout=out.text(),
        stderr=err.text(),
        stdout_truncated=out.truncated,
        stderr_truncated=err.truncated,
        reason=reason,
    )
