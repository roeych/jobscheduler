"""Single-instance enforcement: an exclusive flock held for the process lifetime."""

from __future__ import annotations

import fcntl
import os

from sqlalchemy.engine import make_url


class AlreadyRunningError(RuntimeError):
    pass


def lock_path_for(database_url: str) -> str | None:
    """`<db file>.lock` for file-backed SQLite; None otherwise (no lock)."""
    url = make_url(database_url)
    if url.get_backend_name() != "sqlite" or not url.database or url.database == ":memory:":
        return None
    return f"{url.database}.lock"


class InstanceLock:
    def __init__(self, path: str) -> None:
        self.path = path
        self._fd: int | None = None

    def acquire(self) -> None:
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise AlreadyRunningError(
                f"another scheduler instance holds {self.path}; only one instance may run"
            ) from exc
        self._fd = fd

    def release(self) -> None:
        if self._fd is not None:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
            os.close(self._fd)
            self._fd = None
