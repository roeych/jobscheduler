from datetime import UTC, datetime

from jobscheduler.triggers import next_due, validate_cron, validate_timezone

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def test_interval_is_fixed_rate_from_anchor():
    kw = dict(cron=None, interval_seconds=60, timezone="UTC", anchor_at=T0)
    assert next_due(after=T0, **kw) == datetime(2026, 1, 1, 12, 1, tzinfo=UTC)
    # a late observer still lands on the anchor grid (no drift)
    assert next_due(after=datetime(2026, 1, 1, 12, 5, 30, tzinfo=UTC), **kw) == datetime(
        2026, 1, 1, 12, 6, tzinfo=UTC
    )


def test_cron_respects_timezone():
    # 02:00 daily in Asia/Jerusalem (UTC+2 in January) == 00:00 UTC
    got = next_due(
        cron="0 2 * * *",
        interval_seconds=None,
        timezone="Asia/Jerusalem",
        anchor_at=T0,
        after=T0,
    )
    assert got == datetime(2026, 1, 2, 0, 0, tzinfo=UTC)


def test_validators():
    assert validate_cron("*/5 * * * *")
    assert not validate_cron("not a cron")
    assert not validate_cron("* * * *")
    assert not validate_cron("0 0 31 2 *")  # Feb 31: never fires
    assert validate_cron("0 0 29 2 *")  # leap day: fires
    assert validate_timezone("Europe/Berlin")
    assert not validate_timezone("Mars/Base")
