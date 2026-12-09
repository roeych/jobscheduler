"""Restart recovery decided by each job's status file and lock (see Scheduler.recover).

The service "restarts" by leaving one app's lifespan and entering a new one on the same database.
Shutdown leaves running jobs alive (graceful stop), which is exactly what a restart on a host sees.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from jobscheduler import scheduler as scheduler_mod
from jobscheduler.api import create_app
from jobscheduler.config import Settings
from jobscheduler.models import Run
from jobscheduler.output import lock_held

DUE = datetime(2026, 1, 1, 12, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _fast_poll(monkeypatch):
    monkeypatch.setattr(scheduler_mod, "ADOPT_POLL_SECONDS", 0.05)


@asynccontextmanager
async def service(tmp_path, clock):
    settings = Settings(
        database_url=f"sqlite+aiosqlite:///{tmp_path / 'test.db'}", shutdown_grace_seconds=0
    )
    app = create_app(settings, clock, start_scheduler=False)
    async with app.router.lifespan_context(app):
        yield app


async def create(app, command: str, **over) -> str:
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test/api/v1") as client:
        body = {"name": "job", "interval_seconds": 60, "command": command, **over}
        r = await client.post("/schedules", json=body)
        assert r.status_code == 201, r.text
        return r.json()["id"]


async def all_runs(app):
    async with app.state.sessions() as s:
        return (await s.scalars(select(Run).order_by(Run.id))).all()


async def start_and_abandon(tmp_path, clock, command: str, **over):
    """First instance: claim one run, then shut down leaving the job running."""
    async with service(tmp_path, clock) as app:
        sid = await create(app, command, **over)
        clock.advance(seconds=60)
        [run_id] = await app.state.scheduler.tick()
        await asyncio.sleep(0.3)  # the job has started
    return sid, run_id


async def test_job_still_running_is_adopted_and_its_result_recorded(tmp_path, clock):
    marker = tmp_path / "count"
    sid, run_id = await start_and_abandon(
        tmp_path, clock, f"echo x >> {marker}; sleep 1; echo done; exit 4"
    )
    async with service(tmp_path, clock) as app:
        sched = app.state.scheduler
        assert await sched.recover() == []  # nothing re-run: the job is alive
        [run] = await all_runs(app)
        assert run.status == "running" and "adopted after restart" in run.reason
        assert sched.in_flight == 1  # the schedule counts as busy
        clock.advance(seconds=60)
        assert await sched.tick() == []  # overlapping occurrence is skipped
        await sched.wait_idle()
        first, skipped = await all_runs(app)
    assert (first.id, first.status, first.exit_code, first.attempt) == (run_id, "failed", 4, 1)
    assert first.stdout == "done\n"  # output written after the restart is kept
    assert first.reason == (
        "adopted after restart: job still running; result taken from the job's status file"
    )
    assert skipped.status == "skipped" and f"previous run {run_id} still running" in skipped.reason
    assert marker.read_text() == "x\n"  # executed exactly once
    assert sched.metrics.value("jobscheduler_adopted_runs_total") == 1


async def test_finished_while_down_is_recorded_not_rerun(tmp_path, clock):
    marker = tmp_path / "count"
    await start_and_abandon(tmp_path, clock, f"echo x >> {marker}; sleep 0.5")
    await asyncio.sleep(0.5)  # the job finishes while no service is running
    async with service(tmp_path, clock) as app:
        assert await app.state.scheduler.recover() == []
        [run] = await all_runs(app)
        assert (run.status, run.exit_code, run.success) == ("succeeded", 0, True)
        assert run.reason == (
            "service stopped before the result was saved; result taken from the job's status file"
        )
        assert run.duration_ms is not None
        assert list(app.state.scheduler._output.dir.iterdir()) == []
    assert marker.read_text() == "x\n"


async def test_job_dead_without_exit_line_is_rerun(tmp_path, clock):
    marker = tmp_path / "count"
    sid, run_id = await start_and_abandon(tmp_path, clock, f"echo x >> {marker}; sleep 5")
    async with service(tmp_path, clock) as app:
        sched = app.state.scheduler
        [st] = sched._output.dir.glob("*.status")
        [first] = await all_runs(app)
        os.killpg(first.pid, signal.SIGKILL)  # what a container stop does to the job
        await asyncio.sleep(0.2)
        assert not lock_held(st)
        await app.state.service.pause(sid)  # recovery re-runs even if paused since
        assert len(await sched.recover()) == 1
        first, second = await all_runs(app)
        assert (first.status, first.reason) == ("interrupted", "service stopped while running")
        assert second.attempt == 2 and second.due_at == first.due_at
        for _ in range(50):  # until the re-run has started
            if marker.read_text() == "x\nx\n":
                break
            await asyncio.sleep(0.05)
        await sched.cancel_schedule(sid)  # don't wait out the 5 s re-run
    assert marker.read_text() == "x\nx\n"  # at-least-once: the occurrence ran again


async def test_adopted_job_that_dies_is_rerun(tmp_path, clock):
    sid, run_id = await start_and_abandon(tmp_path, clock, "sleep 1; kill -9 $$")
    async with service(tmp_path, clock) as app:
        sched = app.state.scheduler
        await sched.recover()
        await asyncio.sleep(1.3)  # the adopted job dies; its watcher re-runs the occurrence
        await sched.wait_idle()
        first, second = (await all_runs(app))[:2]
    assert first.status == "interrupted"
    assert first.reason == (
        "adopted after restart: job still running; job ended without writing its exit line"
    )
    assert (second.attempt, second.due_at) == (2, first.due_at)
    assert second.reason.startswith("re-run: attempt 1 was interrupted")  # (it kills itself too)


async def test_adopted_job_times_out(tmp_path, clock):
    sid, run_id = await start_and_abandon(tmp_path, clock, "sleep 3", timeout_seconds=600)
    async with service(tmp_path, clock) as app:
        sched = app.state.scheduler
        await sched.recover()
        [st] = sched._output.dir.glob("*.status")
        clock.advance(seconds=700)  # past started_at + timeout
        await sched.wait_idle()
        [run] = await all_runs(app)
        assert run.status == "timed_out" and run.success is False
        assert run.reason.startswith("adopted after restart: job still running; timed out after")
        if sys.platform == "linux":  # /proc proves the group is the job's: it is killed
            assert run.reason.endswith("group killed")
            await asyncio.sleep(0.2)
            assert not lock_held(st) or not st.exists()
        else:
            assert "cannot prove the process group is the job's" in run.reason
        assert list(sched._output.dir.iterdir()) == []


async def test_delete_stops_watching_an_adopted_job(tmp_path, clock):
    sid, run_id = await start_and_abandon(tmp_path, clock, "sleep 2")
    async with service(tmp_path, clock) as app:
        sched = app.state.scheduler
        await sched.recover()
        assert sched.in_flight == 1
        await app.state.service.delete(sid)
        await sched.cancel_schedule(sid)  # what DELETE /schedules/{id} does
        assert sched.in_flight == 0
        assert await all_runs(app) == []
        assert list(sched._output.dir.iterdir()) == []
