"""Job output lives in per-run files while the job runs; only a bounded tail is ever read.

The child writes straight to `<dir>/<run_id>.stdout|.stderr` (no pipes, no in-memory buffers).
The tail is read on demand: when the run finishes (stored in the DB), when a running run is
inspected through the API, and when recovery closes an interrupted run. Files are deleted once the
tail is stored.
"""

from __future__ import annotations

import contextlib
import os
from dataclasses import dataclass
from pathlib import Path

_SUFFIXES = (".stdout", ".stderr")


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

    def exists(self, run_id: int) -> bool:
        return any(p.exists() for p in self.paths(run_id))

    def tail(self, run_id: int) -> tuple[Tail, Tail]:
        out, err = self.paths(run_id)
        return tail_file(out, self.limit), tail_file(err, self.limit)

    def discard(self, run_id: int) -> None:
        for p in self.paths(run_id):
            with contextlib.suppress(FileNotFoundError):
                p.unlink()

    def wipe(self) -> None:
        """Remove every output file (startup, after recovery stored what it needed)."""
        for p in self.dir.iterdir():
            if p.suffix in _SUFFIXES:
                with contextlib.suppress(FileNotFoundError):
                    p.unlink()
