from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass

from sqlalchemy.engine import make_url


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite+aiosqlite:///./scheduler.db"
    max_concurrent_runs: int = 16
    default_timeout_seconds: int = 3600
    output_limit_bytes: int = 8192
    shutdown_grace_seconds: float = 30.0
    start_delay_warn_seconds: float = 5.0
    output_dir: str | None = None  # default: see resolved_output_dir()
    log_level: str = "INFO"

    @classmethod
    def from_env(cls) -> Settings:
        d = cls()
        return cls(
            database_url=os.environ.get("DATABASE_URL", d.database_url),
            max_concurrent_runs=int(os.environ.get("MAX_CONCURRENT_RUNS", d.max_concurrent_runs)),
            default_timeout_seconds=int(
                os.environ.get("DEFAULT_TIMEOUT_SECONDS", d.default_timeout_seconds)
            ),
            output_limit_bytes=int(os.environ.get("OUTPUT_LIMIT_BYTES", d.output_limit_bytes)),
            shutdown_grace_seconds=float(
                os.environ.get("SHUTDOWN_GRACE_SECONDS", d.shutdown_grace_seconds)
            ),
            log_level=os.environ.get("LOG_LEVEL", d.log_level),
            output_dir=os.environ.get("OUTPUT_DIR") or None,
            start_delay_warn_seconds=float(
                os.environ.get("START_DELAY_WARN_SECONDS", d.start_delay_warn_seconds)
            ),
        )

    def resolved_output_dir(self) -> str:
        """OUTPUT_DIR, else `run-output/` next to a SQLite file (same volume), else a temp dir."""
        if self.output_dir:
            return self.output_dir
        url = make_url(self.database_url)
        if url.get_backend_name() == "sqlite" and url.database and url.database != ":memory:":
            return os.path.join(os.path.dirname(os.path.abspath(url.database)), "run-output")
        return os.path.join(tempfile.gettempdir(), "jobscheduler-output")
