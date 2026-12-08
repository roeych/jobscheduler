from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from croniter import CroniterBadDateError, croniter


def validate_cron(expr: str) -> bool:
    """Syntactically valid 5-field (or @alias) cron that actually fires (rejects e.g. Feb 31)."""
    if not (croniter.is_valid(expr) and (expr.startswith("@") or len(expr.split()) == 5)):
        return False
    try:
        croniter(expr, datetime.now(UTC)).get_next(datetime)
    except CroniterBadDateError:
        return False
    return True


def validate_timezone(name: str) -> bool:
    try:
        ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        return False
    return True


def next_due(
    *,
    cron: str | None,
    interval_seconds: int | None,
    timezone: str,
    anchor_at: datetime,
    after: datetime,
) -> datetime:
    """First occurrence strictly after `after` (aware UTC in, aware UTC out)."""
    if cron is not None:
        local = after.astimezone(ZoneInfo(timezone))
        nxt = croniter(cron, local).get_next(datetime)
        return nxt.astimezone(UTC)
    assert interval_seconds is not None
    step = timedelta(seconds=interval_seconds)
    if after < anchor_at:
        return anchor_at + step
    k = (after - anchor_at) // step + 1
    return anchor_at + k * step


def latest_cron_at_or_before(cron: str, timezone: str, now: datetime) -> datetime:
    """Newest cron occurrence <= `now` (aware UTC). croniter's get_prev is strictly-before."""
    start = (now + timedelta(microseconds=1)).astimezone(ZoneInfo(timezone))
    return croniter(cron, start).get_prev(datetime).astimezone(UTC)
