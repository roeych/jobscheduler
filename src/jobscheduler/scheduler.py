"""The scheduler loop: claims due occurrences atomically, then executes them.

Core invariant (at-least-once): a Run row with status 'running' is COMMITTED, together with
advancing the schedule's next_due_at, BEFORE the process is spawned. If the service dies at any
point after that commit, the row is still 'running' and startup recovery re-runs it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import datetime, timedelta

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .clock import Clock
from .config import Settings
from .executor import ExecSpec, execute
from .models import Run, Schedule
from .service import ScheduleService
from .triggers import latest_cron_at_or_before, next_due

log = logging.getLogger(__name__)

MAX_IDLE_SECONDS = 30.0  # safety re-check even if nothing wakes us
MISSED_ROW_CAP = 100
MAX_ATTEMPTS = 3  # per occurrence; only crash/shutdown interruptions cause another attempt


def _next(row: Schedule, after: datetime) -> datetime:
    return next_due(
        cron=row.cron,
        interval_seconds=row.interval_seconds,
        timezone=row.timezone,
        anchor_at=row.anchor_at,
        after=after,
    )


def overdue(row: Schedule, now: datetime) -> tuple[list[datetime], datetime, int, bool]:
    """Split overdue occurrences into (missed[:cap], latest, total_missed, exact).

    `latest` is the newest occurrence <= now (the one that runs). `total_missed` counts the
    occurrences before it; when `exact` is False it is only a lower bound (cap + 1), because
    counting further would cost one croniter step per missed occurrence. Requires due <= now.
    """
    due = row.next_due_at
    assert due is not None and due <= now
    if row.interval_seconds is not None:
        step = timedelta(seconds=row.interval_seconds)
        total = (now - due) // step
        missed = [due + i * step for i in range(min(total, MISSED_ROW_CAP))]
        return missed, due + total * step, total, True
    assert row.cron is not None
    latest = max(due, latest_cron_at_or_before(row.cron, row.timezone, now))
    missed: list[datetime] = []
    cur = due
    while cur < latest and len(missed) < MISSED_ROW_CAP:
        missed.append(cur)
        cur = _next(row, cur)
    if cur >= latest:
        return missed, latest, len(missed), True
    return missed, latest, len(missed) + 1, False  # at least one more, uncounted


class Scheduler:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        service: ScheduleService,
        settings: Settings,
        clock: Clock,
    ) -> None:
        self._sessions = sessions
        self._service = service
        self._settings = settings
        self._clock = clock
        self._sem = asyncio.Semaphore(settings.max_concurrent_runs)
        self._tasks: dict[int, tuple[str, asyncio.Task[None]]] = {}
        self._loop_task: asyncio.Task[None] | None = None
        self._stopping = False

    # -- lifecycle -------------------------------------------------------------------------

    def start(self) -> None:
        self._loop_task = asyncio.create_task(self._run_forever(), name="scheduler-loop")

    @property
    def alive(self) -> bool:
        return self._loop_task is not None and not self._loop_task.done()

    async def stop(self, grace_seconds: float) -> None:
        """Stop claiming; let in-flight runs finish for `grace_seconds`, then kill them.

        Killed runs are left 'running' in the DB on purpose: startup recovery treats them exactly
        like a crash (one code path for the guarantee).
        """
        self._stopping = True
        self._service.wake.set()
        if self._loop_task is not None:
            await self._loop_task
        tasks = [t for _, t in self._tasks.values()]
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=grace_seconds)
            for t in pending:
                t.cancel()
            await asyncio.gather(*pending, return_exceptions=True)

    async def cancel_schedule(self, schedule_id: str) -> None:
        """Kill in-flight runs of a (deleted) schedule."""
        tasks = [t for sid, t in self._tasks.values() if sid == schedule_id]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def wait_idle(self) -> None:
        """Wait for all in-flight runs to finish (tests)."""
        while self._tasks:
            await asyncio.gather(
                *(t for _, t in list(self._tasks.values())), return_exceptions=True
            )

    async def _run_forever(self) -> None:
        while not self._stopping:
            self._service.wake.clear()
            try:
                await self.tick()
                delay = await self._seconds_until_next_due()
            except Exception:
                log.exception("scheduler tick failed")
                delay = 1.0
            if self._stopping:
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._service.wake.wait(), delay)

    async def _seconds_until_next_due(self) -> float:
        async with self._sessions() as session:
            nxt = await session.scalar(
                select(func.min(Schedule.next_due_at)).where(Schedule.state == "active")
            )
        if nxt is None:
            return MAX_IDLE_SECONDS
        # SQLite's MIN() bypasses the column type; normalise to aware UTC.
        if isinstance(nxt, str):
            nxt = datetime.fromisoformat(nxt)
        if nxt.tzinfo is None:
            nxt = nxt.replace(tzinfo=self._clock.now().tzinfo)
        secs = (nxt - self._clock.now()).total_seconds()
        return max(0.0, min(secs, MAX_IDLE_SECONDS))

    # -- recovery --------------------------------------------------------------------------

    async def recover(self) -> list[int]:
        """Run once at startup, before the loop. Returns the run ids of re-started attempts.

        Every 'running' row is abandoned: only one instance can exist (instance lock) and it has
        just started. Each is marked 'interrupted' and, below MAX_ATTEMPTS, a new attempt for the
        same due_at is claimed in the same transaction (then spawned) -- the at-least-once path.
        No process is signalled: we cannot safely tell a leftover child from a reused pid.
        """
        now = self._clock.now()
        claimed: list[tuple[Run, ExecSpec]] = []
        async with self._service.state_lock, self._sessions() as session:
            stale = (
                await session.scalars(select(Run).where(Run.status == "running").order_by(Run.id))
            ).all()
            for run in stale:
                run.status = "interrupted"
                run.success = False
                run.finished_at = now
                note = "service stopped while running"
                if run.attempt >= MAX_ATTEMPTS:
                    note += f"; max attempts ({MAX_ATTEMPTS}) reached, not re-run"
                    log.error("run=%s gave up after %s attempts", run.id, run.attempt)
                else:
                    schedule = await session.get(Schedule, run.schedule_id)
                    assert schedule is not None  # FK cascade guarantees it
                    retry = Run(
                        schedule_id=run.schedule_id,
                        due_at=run.due_at,
                        attempt=run.attempt + 1,
                        status="running",
                        reason=f"re-run: attempt {run.attempt} was interrupted",
                    )
                    session.add(retry)
                    claimed.append((retry, self._spec(schedule)))
                run.reason = f"{run.reason}; {note}" if run.reason else note
            await session.commit()
        for run, spec in claimed:
            log.warning("recovered run=%s due=%s attempt=%s", run.id, run.due_at, run.attempt)
            self._spawn(run.id, run.schedule_id, spec, run.reason)
        return [run.id for run, _ in claimed]

    # -- claim -----------------------------------------------------------------------------

    async def tick(self) -> list[int]:
        """Claim every due occurrence in one transaction, then spawn. Returns spawned run ids."""
        now = self._clock.now()
        claimed: list[tuple[Run, ExecSpec]] = []
        async with self._service.state_lock, self._sessions() as session:
            due_rows = (
                await session.scalars(
                    select(Schedule)
                    .where(Schedule.state == "active", Schedule.next_due_at <= now)
                    .order_by(Schedule.next_due_at)
                )
            ).all()
            if not due_rows:
                return []
            busy = set(
                (
                    await session.scalars(
                        select(Run.schedule_id).where(
                            Run.status == "running",
                            Run.schedule_id.in_([r.id for r in due_rows]),
                        )
                    )
                ).all()
            )
            for row in due_rows:
                missed, latest, total, exact = overdue(row, now)
                for i, d in enumerate(missed):
                    reason = f"missed; coalesced into the run due {latest.isoformat()}"
                    if i == len(missed) - 1 and total > len(missed):
                        reason += (
                            f" (+{total - len(missed)} further missed, not recorded)"
                            if exact
                            else " (+more further missed, not recorded or counted)"
                        )
                    session.add(
                        Run(schedule_id=row.id, due_at=d, attempt=1, status="missed", reason=reason)
                    )
                count = str(total) if exact else f">={total}"
                if row.id in busy:
                    session.add(
                        Run(
                            schedule_id=row.id,
                            due_at=latest,
                            attempt=1,
                            status="skipped",
                            reason="previous run still running",
                        )
                    )
                else:
                    run = Run(
                        schedule_id=row.id,
                        due_at=latest,
                        attempt=1,
                        status="running",
                        reason=f"late: {count} earlier occurrence(s) missed" if total else None,
                    )
                    session.add(run)
                    claimed.append((run, self._spec(row)))
                row.next_due_at = _next(row, now)
            await session.commit()  # <-- the claim. Nothing has been spawned yet.

        for run, spec in claimed:
            log.info("claimed run=%s schedule=%s due=%s", run.id, run.schedule_id, run.due_at)
            self._spawn(run.id, run.schedule_id, spec, run.reason)
        return [run.id for run, _ in claimed]

    def _spec(self, row: Schedule) -> ExecSpec:
        return ExecSpec(
            command=row.command,
            env=row.env,
            cwd=row.cwd,
            timeout_seconds=row.timeout_seconds or self._settings.default_timeout_seconds,
        )

    # -- execute ---------------------------------------------------------------------------

    def _spawn(
        self, run_id: int, schedule_id: str, spec: ExecSpec, claim_reason: str | None
    ) -> None:
        task = asyncio.create_task(self._execute(run_id, spec, claim_reason), name=f"run-{run_id}")
        self._tasks[run_id] = (schedule_id, task)
        task.add_done_callback(lambda _t: self._tasks.pop(run_id, None))

    async def _update_running(self, run_id: int, **values: object) -> None:
        # Guarded on status so a finished/recovered row is never overwritten.
        async with self._sessions() as session:
            await session.execute(
                update(Run).where(Run.id == run_id, Run.status == "running").values(**values)
            )
            await session.commit()

    async def _execute(self, run_id: int, spec: ExecSpec, claim_reason: str | None) -> None:
        try:
            async with self._sem:
                started = self._clock.now()

                async def on_start(pid: int) -> None:
                    await self._update_running(run_id, started_at=started, pid=pid)
                    log.info("started run=%s pid=%s", run_id, pid)

                result = await execute(
                    spec, output_limit=self._settings.output_limit_bytes, on_start=on_start
                )
                await self._update_running(
                    run_id,
                    status=result.status,
                    success=result.success,
                    started_at=started,
                    finished_at=self._clock.now(),
                    duration_ms=result.duration_ms,
                    exit_code=result.exit_code,
                    pid=result.pid,
                    stdout=result.stdout,
                    stderr=result.stderr,
                    stdout_truncated=result.stdout_truncated,
                    stderr_truncated=result.stderr_truncated,
                    # keep the claim-time note (e.g. "late: ...") alongside any execution note
                    reason="; ".join(x for x in (claim_reason, result.reason) if x) or None,
                )
                log.info(
                    "finished run=%s status=%s exit=%s", run_id, result.status, result.exit_code
                )
        except asyncio.CancelledError:
            # Row intentionally left 'running': recovery re-runs it (or it was deleted).
            log.warning("run=%s cancelled; process group killed", run_id)
            raise
        except Exception:
            # Row stays 'running' -> recovered and re-run on next start (at-least-once).
            log.exception("run=%s failed to execute/record", run_id)
