import asyncio
from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from jobscheduler.models import Run

T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


async def make(client, **over):
    body = {"name": "job", "interval_seconds": 60, "command": "echo hello", **over}
    r = await client.post("/schedules", json=body)
    assert r.status_code == 201, r.text
    return r.json()


async def runs(app, schedule_id):
    async with app.state.sessions() as s:
        rows = await s.scalars(select(Run).where(Run.schedule_id == schedule_id).order_by(Run.id))
        return rows.all()


async def test_nothing_due_nothing_claimed(client, app):
    await make(client)
    assert await app.state.scheduler.tick() == []


async def test_due_occurrence_runs_once_and_is_recorded(client, app, clock):
    s = await make(client, command="echo hello; echo oops >&2")
    clock.advance(seconds=60)
    sched = app.state.scheduler
    # concurrent ticks at the same instant must not double-claim
    results = await asyncio.gather(sched.tick(), sched.tick())
    assert sorted(len(r) for r in results) == [0, 1]
    await sched.wait_idle()
    [run] = await runs(app, s["id"])
    assert run.status == "succeeded" and run.success and run.exit_code == 0
    assert run.due_at == datetime(2026, 1, 1, 12, 1, tzinfo=UTC)
    assert run.started_at == clock.now() and run.finished_at is not None
    assert run.stdout == "hello\n" and run.stderr == "oops\n" and run.attempt == 1
    got = (await client.get(f"/schedules/{s['id']}")).json()
    assert got["next_due_at"].startswith("2026-01-01T12:02:00")


async def test_failure_recorded(client, app, clock):
    s = await make(client, command="exit 7")
    clock.advance(seconds=60)
    await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    [run] = await runs(app, s["id"])
    assert run.status == "failed" and run.success is False and run.exit_code == 7


async def test_misfire_coalesces_into_one_late_run(client, app, clock):
    s = await make(client)
    clock.advance(seconds=5 * 60 + 30)  # occurrences 12:01..12:05 overdue
    assert len(await app.state.scheduler.tick()) == 1
    await app.state.scheduler.wait_idle()
    rows = await runs(app, s["id"])
    assert [r.status for r in rows] == ["missed"] * 4 + ["succeeded"]
    assert [r.due_at.minute for r in rows] == [1, 2, 3, 4, 5]
    assert rows[-1].reason == "late: 4 earlier occurrence(s) missed"
    got = (await client.get(f"/schedules/{s['id']}")).json()
    assert got["next_due_at"].startswith("2026-01-01T12:06:00")


async def test_overlap_is_skipped_and_recorded(client, app, clock):
    s = await make(client, command="sleep 2")
    sched = app.state.scheduler
    clock.advance(seconds=60)
    assert len(await sched.tick()) == 1
    clock.advance(seconds=60)
    assert await sched.tick() == []  # previous still running
    await sched.wait_idle()
    rows = await runs(app, s["id"])
    assert [r.status for r in rows] == ["succeeded", "skipped"]
    assert rows[1].reason == f"previous run {rows[0].id} still running"


async def test_paused_schedule_is_not_claimed(client, app, clock):
    s = await make(client)
    await client.post(f"/schedules/{s['id']}/pause")
    clock.advance(hours=1)
    assert await app.state.scheduler.tick() == []
    assert await runs(app, s["id"]) == []


async def test_delete_kills_in_flight_run(client, app, clock, tmp_path):
    marker = tmp_path / "survived"
    s = await make(client, command=f"sleep 1.5; touch {marker}")
    clock.advance(seconds=60)
    await app.state.scheduler.tick()
    await asyncio.sleep(0.3)
    assert (await client.delete(f"/schedules/{s['id']}")).status_code == 204
    await asyncio.sleep(1.8)
    assert not marker.exists()
    assert await runs(app, s["id"]) == []  # history cascaded


async def test_timeout_recorded(client, app, clock):
    s = await make(client, command="sleep 10", timeout_seconds=1)
    clock.advance(seconds=60)
    await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    [run] = await runs(app, s["id"])
    assert run.status == "timed_out" and run.success is False and run.exit_code is None


async def test_real_loop_with_real_clock(tmp_path):
    import httpx

    from jobscheduler.api import create_app
    from jobscheduler.config import Settings

    app = create_app(Settings(database_url=f"sqlite+aiosqlite:///{tmp_path / 'live.db'}"))
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            assert (await c.get("/healthz")).json() == {"status": "ok"}
            r = await c.post(
                "/api/v1/schedules",
                json={"name": "tick", "interval_seconds": 1, "command": "echo live"},
            )
            sid = r.json()["id"]
            await asyncio.sleep(2.6)
            items = (await c.get(f"/api/v1/schedules/{sid}/runs")).json()["items"]
    finished = [i for i in items if i["status"] == "succeeded"]
    assert len(finished) >= 2 and all(i["stdout"] == "live\n" for i in finished)
    assert len({i["due_at"] for i in items}) == len(items)  # never two runs for one occurrence


async def test_missed_row_cap_interval_exact(client, app, clock):
    s = await make(client)
    clock.advance(seconds=120 * 60 + 30)  # due 12:01 .. 14:00 -> 119 missed + 1 run
    await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    rows = await runs(app, s["id"])
    missed = [r for r in rows if r.status == "missed"]
    assert len(missed) == 100
    assert missed[0].due_at == datetime(2026, 1, 1, 12, 1, tzinfo=UTC)
    assert missed[-1].due_at == datetime(2026, 1, 1, 13, 40, tzinfo=UTC)
    assert missed[-1].reason.endswith("(+19 further missed, not recorded)")
    assert rows[-1].due_at == datetime(2026, 1, 1, 14, 0, tzinfo=UTC)
    assert rows[-1].reason == "late: 119 earlier occurrence(s) missed"


async def test_missed_row_cap_cron_lower_bound(client, app, clock):
    s = await make(client, interval_seconds=None, cron="* * * * *")
    clock.advance(days=30)  # ~43k occurrences; must not walk them all
    await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    rows = await runs(app, s["id"])
    assert [r.status for r in rows].count("missed") == 100
    assert rows[99].reason.endswith("(+more further missed, not recorded or counted)")
    assert rows[-1].due_at == datetime(2026, 1, 31, 12, 0, tzinfo=UTC)  # latest <= now
    assert rows[-1].reason == "late: >=101 earlier occurrence(s) missed"
    got = (await client.get(f"/schedules/{s['id']}")).json()
    assert got["next_due_at"].startswith("2026-01-31T12:01:00")


async def test_cron_misfire_exact_under_cap(client, app, clock):
    s = await make(client, interval_seconds=None, cron="*/10 * * * *")
    clock.advance(minutes=35)  # due 12:10, 12:20, 12:30 -> 2 missed + run 12:30
    await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    rows = await runs(app, s["id"])
    assert [(r.status, r.due_at.minute) for r in rows] == [
        ("missed", 10),
        ("missed", 20),
        ("succeeded", 30),
    ]
    assert rows[-1].reason == "late: 2 earlier occurrence(s) missed"


async def _insert_running(app, schedule_id, attempt):
    async with app.state.sessions() as s:
        run = Run(
            schedule_id=schedule_id,
            due_at=datetime(2026, 1, 1, 12, 1, tzinfo=UTC),
            attempt=attempt,
            status="running",
            started_at=datetime(2026, 1, 1, 12, 1, tzinfo=UTC),
        )
        s.add(run)
        await s.commit()
        return run.id


async def test_recover_reruns_interrupted_occurrence(client, app):
    s = await make(client, command="echo again")
    await client.post(f"/schedules/{s['id']}/pause")  # recovery re-runs even if paused since
    await _insert_running(app, s["id"], attempt=1)
    assert len(await app.state.scheduler.recover()) == 1
    await app.state.scheduler.wait_idle()
    first, second = await runs(app, s["id"])
    assert (first.status, first.attempt, first.success) == ("interrupted", 1, False)
    assert first.reason == "service stopped before the command started"  # no status file
    assert (second.status, second.attempt, second.due_at) == ("succeeded", 2, first.due_at)
    assert second.stdout == "again\n"
    assert second.reason == "re-run: attempt 1 was interrupted"
    assert second.start_delay_ms is None and second.claimed_at is not None  # recovery: not metered
    assert second.started_at is not None
    assert app.state.scheduler.metrics.value("jobscheduler_recovered_runs_total") == 1
    assert await app.state.scheduler.recover() == []  # idempotent


async def test_recover_gives_up_after_max_attempts(client, app):
    s = await make(client)
    await _insert_running(app, s["id"], attempt=3)
    assert await app.state.scheduler.recover() == []
    [run] = await runs(app, s["id"])
    assert run.status == "interrupted" and "max attempts (3) reached" in run.reason


async def test_second_instance_refused(tmp_path):
    import pytest

    from jobscheduler.api import create_app
    from jobscheduler.config import Settings
    from jobscheduler.instance_lock import AlreadyRunningError

    settings = Settings(database_url=f"sqlite+aiosqlite:///{tmp_path / 'one.db'}")
    first = create_app(settings, start_scheduler=False)
    async with first.router.lifespan_context(first):
        second = create_app(settings, start_scheduler=False)
        with pytest.raises(AlreadyRunningError):
            async with second.router.lifespan_context(second):
                pass
    # released on shutdown
    third = create_app(settings, start_scheduler=False)
    async with third.router.lifespan_context(third):
        pass


async def test_running_run_shows_live_tail_from_file(client, app, clock):
    s = await make(client, command="echo partial; sleep 1.5; echo rest")
    clock.advance(seconds=60)
    [run_id] = await app.state.scheduler.tick()
    await asyncio.sleep(0.5)
    live = (await client.get(f"/schedules/{s['id']}/runs/{run_id}")).json()
    assert live["status"] == "running" and live["stdout"] == "partial\n"
    await app.state.scheduler.wait_idle()
    done = (await client.get(f"/schedules/{s['id']}/runs/{run_id}")).json()
    assert done["status"] == "succeeded" and done["stdout"] == "partial\nrest\n"
    assert list(app.state.scheduler._output.dir.iterdir()) == []  # files removed once stored


@pytest.mark.parametrize("job_finished", [True, False])
async def test_stuck_run_is_repaired_at_next_occurrence(client, app, clock, caplog, job_finished):
    s = await make(client, command="echo out-$RANDOM; exit 3")
    sched = app.state.scheduler
    real_update = sched._update_running

    async def fail_final_record(run_id, **values):
        if "status" in values:  # the result write
            raise RuntimeError("db is down")
        await real_update(run_id, **values)

    sched._update_running = fail_final_record
    clock.advance(seconds=60)
    [stuck_id] = await sched.tick()
    await sched.wait_idle()
    assert "failed to execute/record" in caplog.text  # it is logged
    [stuck] = await runs(app, s["id"])
    assert stuck.status == "running"  # stuck: the result never made it to the DB
    [status_file] = sched._output.dir.glob("*.status")
    assert status_file.read_text().splitlines()[-1] == "exit 3"
    if not job_finished:  # as if the job had died before writing its exit line
        status_file.write_text(status_file.read_text().splitlines()[0] + "\n")

    sched._update_running = real_update  # DB is back
    clock.advance(seconds=60)
    [current_id] = await sched.tick()  # next occurrence closes the stuck row and runs itself
    await sched.wait_idle()
    assert "closing stuck run" in caplog.text
    first, current = await runs(app, s["id"])
    assert first.id == stuck_id and first.success is False
    if job_finished:  # the job's own status file supplies the result
        assert (first.status, first.exit_code) == ("failed", 3)
        assert first.reason == (
            "result was not recorded; closed at next occurrence; "
            "result taken from the job's status file"
        )
    else:
        assert first.status == "interrupted"
        assert first.reason == "result was not recorded; closed at next occurrence, not re-run"
    assert first.stdout.startswith("out-")  # output recovered from its file
    assert current.id == current_id and current.status == "failed" and current.exit_code == 3
    assert (current.attempt, current.due_at) == (1, datetime(2026, 1, 1, 12, 2, tzinfo=UTC))
    assert list(sched._output.dir.iterdir()) == []  # stuck run's files cleaned up


async def test_long_run_skips_late_occurrence_and_keeps_late_note(client, app, clock):
    s = await make(client, command="sleep 2")
    sched = app.state.scheduler
    clock.advance(seconds=60)
    [long_id] = await sched.tick()
    clock.advance(seconds=3 * 60)  # 12:02, 12:03, 12:04 due while the long run is going
    assert await sched.tick() == []
    await sched.wait_idle()
    rows = await runs(app, s["id"])
    assert [r.status for r in rows] == ["succeeded", "missed", "missed", "skipped"]
    assert (
        rows[-1].reason
        == f"previous run {long_id} still running; late: 2 earlier occurrence(s) missed"
    )


async def test_bad_schedule_is_logged_and_does_not_block_others(client, app, clock, caplog):
    good = await make(client, name="good")
    bad = await make(client, name="bad", interval_seconds=None, cron="* * * * *")
    async with app.state.sessions() as session:  # simulate a cron that stopped resolving
        from jobscheduler.models import Schedule

        row = await session.get(Schedule, bad["id"])
        row.cron = "0 0 31 2 *"
        await session.commit()
    clock.advance(seconds=60)
    assert len(await app.state.scheduler.tick()) == 1  # the good one still runs
    await app.state.scheduler.wait_idle()
    assert "name='bad': cannot compute due times; auto-paused" in caplog.text
    assert [r.status for r in await runs(app, good["id"])] == ["succeeded"]
    assert await runs(app, bad["id"]) == []  # nothing half-written for the bad one
    got = (await client.get(f"/schedules/{bad['id']}")).json()
    assert got["state"] == "paused" and got["next_due_at"] is None  # visible, no spin
    assert got["paused_reason"].startswith("auto-paused: cannot compute due times")
    clock.advance(seconds=60)
    assert len(await app.state.scheduler.tick()) == 1  # only the good one, bad stays paused
    await app.state.scheduler.wait_idle()
    r = await client.post(f"/schedules/{bad['id']}/resume")  # still broken -> refused
    assert r.status_code == 422 and "cannot resume" in r.json()["error"]["message"]
    fixed = {"name": "bad", "cron": "* * * * *", "command": "echo hello"}
    doc = {"version": 1, "schedules": [fixed]}
    assert (await client.post("/schedules/import?on_conflict=replace", json=doc)).status_code == 200
    got = (await client.get(f"/schedules/{bad['id']}")).json()
    assert got["state"] == "active" and got["paused_reason"] is None  # fixed via replace
    # a bad stored schedule must not break reads for everyone
    assert (await client.get("/schedules")).status_code == 200
    exported = (await client.get("/schedules/export")).json()["schedules"]
    assert {e["name"] for e in exported} == {"good", "bad"}


async def test_claim_failure_is_isolated_to_its_schedule(client, app, clock, caplog):
    a = await make(client, name="a")
    b = await make(client, name="b")
    # Make a's claim fail at commit: a row already occupies (a, 12:01, attempt 1).
    async with app.state.sessions() as session:
        session.add(
            Run(
                schedule_id=a["id"],
                due_at=datetime(2026, 1, 1, 12, 1, tzinfo=UTC),
                attempt=1,
                status="succeeded",
            )
        )
        await session.commit()
    clock.advance(seconds=60)
    spawned = await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    assert len(spawned) == 1  # b still claimed and ran
    assert [r.status for r in await runs(app, b["id"])] == ["succeeded"]
    assert f"schedule={a['id']}: claim failed and was rolled back" in caplog.text
    assert app.state.scheduler._claim_failed  # loop backs off instead of spinning
    got = (await client.get(f"/schedules/{a['id']}")).json()
    assert got["next_due_at"].startswith("2026-01-01T12:01:00")  # rolled back: still due
    assert [r.status for r in await runs(app, a["id"])] == [
        "succeeded"
    ]  # only the pre-existing row


async def test_start_delay_is_metered(client, app, clock, caplog):
    import logging

    caplog.set_level(logging.INFO, logger="jobscheduler.scheduler")
    s = await make(client)
    clock.advance(seconds=60 + 3)  # loop "woke" 3 s after due (12:01:03)
    [run_id] = await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    run = (await client.get(f"/schedules/{s['id']}/runs/{run_id}")).json()
    assert run["due_at"].startswith("2026-01-01T12:01:00")
    assert run["claimed_at"].startswith("2026-01-01T12:01:03")
    assert run["start_delay_ms"] == 3000
    assert f"started run={run_id}" in caplog.text and "start_delay_ms=3000" in caplog.text
    assert not [r for r in caplog.records if r.levelname == "WARNING" and "started run" in r.msg]

    clock.advance(seconds=57 + 10)  # next due 12:02, now 12:02:10 -> over the 5 s threshold
    [late_id] = await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()
    late = (await client.get(f"/schedules/{s['id']}/runs/{late_id}")).json()
    assert late["start_delay_ms"] == 10000
    assert any(r.levelname == "WARNING" and r.args and r.args[0] == late_id for r in caplog.records)


async def test_start_delay_includes_waiting_for_a_slot(tmp_path, clock):
    import httpx

    from jobscheduler.api import create_app
    from jobscheduler.config import Settings

    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'q.db'}", max_concurrent_runs=1
    )
    app = create_app(settings, clock, start_scheduler=False)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t/api/v1") as c:
            for n in ("a", "b"):
                body = {"name": n, "interval_seconds": 60, "command": "sleep 0.5"}
                assert (await c.post("/schedules", json=body)).status_code == 201
            clock.advance(seconds=60)
            sched = app.state.scheduler
            ids = await sched.tick()
            await asyncio.sleep(0.2)
            clock.advance(seconds=2)  # second run is still queued behind the cap of 1
            await sched.wait_idle()
            async with app.state.sessions() as session:
                rows = (await session.scalars(select(Run).where(Run.id.in_(ids)))).all()
    delays = sorted(r.start_delay_ms for r in rows)
    assert delays == [0, 2000]  # queueing for a slot counts toward the delay
    assert all(r.claimed_at == r.due_at for r in rows)  # loop lag was zero; the rest is queueing


async def test_metrics_endpoint(client, app, clock):
    import httpx

    await make(client, name="ok", command="true")
    await make(client, name="bad", command="exit 1")
    paused = await make(client, name="p")
    await client.post(f"/schedules/{paused['id']}/pause")
    clock.advance(seconds=60 + 2)  # both due 12:01, claimed 2 s late
    await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
        r = await c.get("/metrics")
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/plain")
    body = r.text
    for line in (
        "jobscheduler_scheduler_up 0",  # loop not started in this fixture
        "jobscheduler_runs_in_flight 0",
        'jobscheduler_schedules{state="active"} 2',
        'jobscheduler_schedules{state="paused"} 1',
        'jobscheduler_runs_total{status="succeeded"} 1',
        'jobscheduler_runs_total{status="failed"} 1',
        "jobscheduler_claim_failures_total 0",
        'jobscheduler_start_delay_seconds_bucket{le="1.0"} 0',
        'jobscheduler_start_delay_seconds_bucket{le="2.0"} 2',
        'jobscheduler_start_delay_seconds_bucket{le="+Inf"} 2',
        "jobscheduler_start_delay_seconds_sum 4.0",
        "jobscheduler_start_delay_seconds_count 2",
    ):
        assert line in body.splitlines(), line
    assert "# TYPE jobscheduler_start_delay_seconds histogram" in body


async def test_pause_between_scan_and_claim_is_honoured(client, app, clock):
    """In-process path: the API pauses after tick() scanned the schedule as due."""
    s = await make(client)
    sched = app.state.scheduler
    real_claim = sched._claim

    async def pause_then_claim(schedule_id):
        await client.post(f"/schedules/{schedule_id}/pause")  # takes state_lock, commits
        return await real_claim(schedule_id)

    sched._claim = pause_then_claim
    clock.advance(seconds=60)
    assert await sched.tick() == []
    assert await runs(app, s["id"]) == []
    assert (await client.get(f"/schedules/{s['id']}")).json()["state"] == "paused"


def _paused(sid):
    from sqlalchemy import update as sql_update

    from jobscheduler.models import Schedule

    return sql_update(Schedule).where(Schedule.id == sid).values(state="paused", next_due_at=None)


def _deleted(sid):
    from sqlalchemy import delete as sql_delete

    from jobscheduler.models import Schedule

    return sql_delete(Schedule).where(Schedule.id == sid)


def _claimed_elsewhere(sid):
    from sqlalchemy import update as sql_update

    from jobscheduler.models import Schedule

    later = datetime(2026, 1, 1, 13, 0, tzinfo=UTC)
    return sql_update(Schedule).where(Schedule.id == sid).values(next_due_at=later)


@pytest.mark.parametrize("change", [_paused, _deleted, _claimed_elsewhere])
async def test_claim_is_conditional_in_the_database(
    client, app, clock, caplog, monkeypatch, change
):
    """Another writer (no app lock, own connection) changes the schedule after _claim has read it
    as active and due, but before _claim writes. The database must refuse the claim."""
    from sqlalchemy.ext.asyncio import AsyncSession

    from jobscheduler.models import Schedule

    s = await make(client)
    real_get = AsyncSession.get
    fired = False

    async def get_then_change(self, entity, ident, *args, **kwargs):
        nonlocal fired
        row = await real_get(self, entity, ident, *args, **kwargs)
        if entity is Schedule and ident == s["id"] and not fired:
            fired = True
            async with app.state.sessions() as other:
                await other.execute(change(s["id"]))
                await other.commit()
        return row

    monkeypatch.setattr(AsyncSession, "get", get_then_change)
    clock.advance(seconds=60)
    spawned = await app.state.scheduler.tick()
    await app.state.scheduler.wait_idle()

    assert fired  # the change really landed between the read and the write
    assert spawned == []
    assert await runs(app, s["id"]) == []  # nothing claimed, nothing half-written
