from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite+aiosqlite:///./scheduler.db"
    max_concurrent_runs: int = 16
    default_timeout_seconds: int = 3600
    output_limit_bytes: int = 8192
    shutdown_grace_seconds: float = 30.0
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
        )
