"""Job output lives in per-run files while the job runs; only a bounded tail is ever read.

The child writes straight to `<dir>/<run_id>.stdout|.stderr` (no pipes, no in-memory buffers).
The tail is read on demand: when the run finishes (stored in the DB), when a running run is
inspected through the API, and when recovery closes an interrupted run. Files are deleted once the
tail is stored.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

_SUFFIXES = (".stdout", ".stderr", ".status")
_START_FORMAT = "%Y-%m-%dT%H:%M:%S%z"  # what the wrapper's `date +...` prints


@dataclass(frozen=True)
class JobStatus:
    """What the job's own wrapper wrote: proof the command started, and how it ended."""

    started_at: datetime | None
    pgid: int | None  # the job's process group (its shell's pid), from the start line
    exit_code: int | None  # None: no exit line (still running, or died mid-run)
    finished_at: datetime | None  # the file's mtime when an exit line exists


def read_status(path: Path) -> JobStatus | None:
    """Parse a status file; None if it doesn't exist (the command never started)."""
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        mtime = path.stat().st_mtime
    except FileNotFoundError:
        return None
    started_at = pgid = exit_code = None
    for line in lines:
        key, *fields = line.split()
        if key == "start" and fields:
            with contextlib.suppress(ValueError):
                started_at = datetime.strptime(fields[0], _START_FORMAT).astimezone(UTC)
            if len(fields) > 1 and fields[1].isdigit():
                pgid = int(fields[1])
        elif key == "exit" and fields:
            with contextlib.suppress(ValueError):
                exit_code = int(fields[0])
    finished_at = datetime.fromtimestamp(mtime, UTC) if exit_code is not None else None
    return JobStatus(started_at, pgid, exit_code, finished_at)


def lock_held(path: Path) -> bool:
    """True if some process of the job still holds the status file's lock (the job is alive).

    The kernel drops the lock when the last process holding the file exits, however it dies.
    """
    try:
        fd = os.open(path, os.O_RDONLY)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    else:
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def group_holds_file(pgid: int, path: Path) -> bool | None:
    """Linux: does a live process of group `pgid` have `path` open? None where /proc is absent.

    With the lock held, a yes proves the group is the job's -- a process group id is not reused
    while the group has members -- so killing the group cannot hit an unrelated process.
    """
    proc = Path("/proc")
    if not (proc / "self" / "fd").is_dir():
        return None
    target = os.path.realpath(path)
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            # fields after the ")" that closes the command name: state ppid pgrp ...
            pgrp = int(stat.rsplit(")", 1)[1].split()[2])
            if pgrp != pgid:
                continue
            for fd in (entry / "fd").iterdir():
                with contextlib.suppress(OSError):
                    if os.path.realpath(fd) == target:
                        return True
        except (OSError, ValueError, IndexError):
            continue
    return False


@dataclass(frozen=True)
class Tail:
    text: str
    truncated: bool


def tail_file(path: Path, limit: int) -> Tail:
    """Last `limit` bytes of `path`, decoded as UTF-8 without starting mid-character."""
    try:
        with path.open("rb") as f:
            size = f.seek(0, os.SEEK_END)
            start = max(0, size - limit)
            f.seek(start)
            data = f.read(limit)
    except FileNotFoundError:
        return Tail("", False)
    truncated = start > 0
    if truncated:
        i = 0
        while i < min(3, len(data)) and (data[i] & 0xC0) == 0x80:
            i += 1
        data = data[i:]
    return Tail(data.decode("utf-8", errors="replace"), truncated)


class OutputStore:
    def __init__(self, directory: str | Path, limit: int) -> None:
        self.dir = Path(directory)
        self.limit = limit
        self.dir.mkdir(parents=True, exist_ok=True)

    def paths(self, run_id: int) -> tuple[Path, Path]:
        return self.dir / f"{run_id}.stdout", self.dir / f"{run_id}.stderr"

    def status_path(self, schedule_id: str, due_at: datetime, attempt: int) -> Path:
        """`<schedule_id>-<YYYYmmddTHHMMSSZ>-<attempt>.status` (no ':' in file names)."""
        due = due_at.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
        return self.dir / f"{schedule_id}-{due}-{attempt}.status"

    def discard_status(self, path: Path) -> None:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()

    def discard_schedule_statuses(self, schedule_id: str) -> None:
        for p in self.dir.glob(f"{schedule_id}-*.status"):
            self.discard_status(p)

    def exists(self, run_id: int) -> bool:
        return any(p.exists() for p in self.paths(run_id))

    def tail(self, run_id: int) -> tuple[Tail, Tail]:
        out, err = self.paths(run_id)
        return tail_file(out, self.limit), tail_file(err, self.limit)

    def discard(self, run_id: int) -> None:
        for p in self.paths(run_id):
            with contextlib.suppress(FileNotFoundError):
                p.unlink()

    def wipe(self, keep: set[Path] = frozenset()) -> None:
        """Remove every output/status file except `keep` (startup, after recovery stored what it
        needed; adopted jobs are still writing theirs)."""
        for p in self.dir.iterdir():
            if p.suffix in _SUFFIXES and p not in keep:
                with contextlib.suppress(FileNotFoundError):
                    p.unlink()
