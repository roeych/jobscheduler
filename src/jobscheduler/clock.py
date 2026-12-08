from __future__ import annotations

from datetime import UTC, datetime


class Clock:
    """Injectable time source; all times are timezone-aware UTC."""

    def now(self) -> datetime:
        return datetime.now(UTC)
