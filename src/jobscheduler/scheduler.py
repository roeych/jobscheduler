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
from .metrics import Metrics
from .models import Run, Schedule
from .output import OutputStore
from .service import ScheduleService
from .triggers import latest_cron_at_or_before, next_due

log = logging.getLogger(__name__)

MAX_IDLE_SECONDS = 30.0  # safety re-check even if nothing wakes us
CLAIM_RETRY_SECONDS = 1.0  # back-off after a failed claim (it stays due; don't spin)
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
        output: OutputStore,
    ) -> None:
        self._sessions = sessions
        self._output = output
        self.metrics = Metrics()
        self._service = service
        self._settings = settings
        self._clock = clock
        self._sem = asyncio.Semaphore(settings.max_concurrent_runs)
        self._tasks: dict[int, tuple[str, asyncio.Task[None]]] = {}
        self._loop_task: asyncio.Task[None] | None = None
        self._stopping = False
        self._claim_failed = False

    # -- lifecycle -------------------------------------------------------------------------

    def start(self) -> None:
        self._loop_task = asyncio.create_task(self._run_forever(), name="scheduler-loop")

    @property
    def in_flight(self) -> int:
        return len(self._tasks)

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
        ids = [rid for rid, (sid, _) in self._tasks.items() if sid == schedule_id]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for rid in ids:
            self._output.discard(rid)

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
                if self._claim_failed:
                    delay = max(delay, CLAIM_RETRY_SECONDS)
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

    # -- interruption (shared by startup recovery and per-tick repair) ----------------------

    async def _interrupt(
        self, session: AsyncSession, run: Run, now: datetime, note: str, *, retry: bool
    ) -> Run | None:
        """Close an abandoned 'running' row; with `retry`, below MAX_ATTEMPTS add the next attempt.

        Keeps whatever output the abandoned attempt left in its files. The caller commits, then
        discards the files and spawns the returned retry -- the same claim-before-spawn rule.
        """
        out, err = self._output.tail(run.id)
        if self._output.exists(run.id):
            run.stdout, run.stdout_truncated = out.text, out.truncated
            run.stderr, run.stderr_truncated = err.text, err.truncated
        run.status = "interrupted"
        run.success = False
        run.finished_at = now
        next_attempt: Run | None = None
        if retry and run.attempt >= MAX_ATTEMPTS:
            note += f"; max attempts ({MAX_ATTEMPTS}) reached, not re-run"
            log.error("run=%s gave up after %s attempts", run.id, run.attempt)
        elif retry:
            next_attempt = Run(
                claimed_at=now,
                schedule_id=run.schedule_id,
                due_at=run.due_at,
                attempt=run.attempt + 1,
                status="running",
                reason=f"re-run: attempt {run.attempt} was interrupted",
            )
            session.add(next_attempt)
        run.reason = f"{run.reason}; {note}" if run.reason else note
        return next_attempt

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
                retry = await self._interrupt(
                    session, run, now, "service stopped while running", retry=True
                )
                if retry is not None:
                    schedule = await session.get(Schedule, run.schedule_id)
                    assert schedule is not None  # FK cascade guarantees it
                    claimed.append((retry, self._spec(schedule)))
            await session.commit()
        self._output.wipe()  # nothing is in flight yet; also clears files of deleted schedules
        self.metrics.inc("jobscheduler_runs_total", len(stale), status="interrupted")
        self.metrics.inc("jobscheduler_recovered_runs_total", len(claimed))
        for run, spec in claimed:
            log.warning("recovered run=%s due=%s attempt=%s", run.id, run.due_at, run.attempt)
            self._spawn(run, spec, meter=False)  # start delay is only metered for tick claims
        return [run.id for run, _ in claimed]

    # -- claim -----------------------------------------------------------------------------

    async def tick(self) -> list[int]:
        """Claim each due schedule in its OWN transaction and spawn right after that commit.

        A failure claiming one schedule is rolled back and logged; the others are unaffected.
        Returns the ids of spawned runs.
        """
        async with self._sessions() as session:
            due_ids = (
                await session.scalars(
                    select(Schedule.id)
                    .where(Schedule.state == "active", Schedule.next_due_at <= self._clock.now())
                    .order_by(Schedule.next_due_at)
                )
            ).all()
        spawned: list[int] = []
        self._claim_failed = False
        for schedule_id in due_ids:
            if self._stopping:
                break
            try:
                run_id = await self._claim(schedule_id)
            except Exception:
                # e.g. DB error at commit: this schedule's claim is rolled back (still due, so it
                # is retried next tick); nothing was spawned for it.
                self._claim_failed = True
                self.metrics.inc("jobscheduler_claim_failures_total")
                log.exception("schedule=%s: claim failed and was rolled back", schedule_id)
                continue
            if run_id is not None:
                spawned.append(run_id)
        return spawned

    async def _claim(self, schedule_id: str) -> int | None:
        """One schedule, one transaction: repair stuck rows, write missed/skipped/running rows,
        advance next_due_at, COMMIT, then spawn. Returns the spawned run id, if any."""
        async with self._service.state_lock, self._sessions() as session:
            now = self._clock.now()  # after the lock: waiting on it must not leave `now` stale
            row = await session.get(Schedule, schedule_id)
            if (
                row is None
                or row.state != "active"
                or row.next_due_at is None
                or row.next_due_at > now
            ):
                return None  # deleted, paused or already claimed since the scan
            seen_due_at = row.next_due_at  # what the conditional claim below compares against

            busy_run_id: int | None = None
            repaired: list[int] = []
            running = (
                await session.scalars(
                    select(Run).where(Run.schedule_id == schedule_id, Run.status == "running")
                )
            ).all()
            for run in running:
                if run.id in self._tasks:  # genuinely in flight in this process (e.g. long run)
                    busy_run_id = run.id
                    continue
                # 'running' in the DB but no task here: its result failed to be recorded
                # (logged when it happened). Close it as interrupted and carry on with the
                # current occurrence -- the stuck occurrence is NOT re-run (decision, see SPEC §10).
                log.warning(
                    "closing stuck run=%s schedule=%s as interrupted (result was never recorded); "
                    "continuing with the current occurrence",
                    run.id,
                    schedule_id,
                )
                repaired.append(run.id)
                await self._interrupt(
                    session,
                    run,
                    now,
                    "result was not recorded; closed at next occurrence, not re-run",
                    retry=False,
                )

            # Compute everything that can fail before writing occurrence rows.
            try:
                missed, latest, total, exact = overdue(row, now)
                next_due_at = _next(row, now)
            except Exception as exc:
                log.exception(
                    "schedule=%s name=%r: cannot compute due times; auto-paused", row.id, row.name
                )
                # Pause it: visible in the API (state + paused_reason), and the loop can't spin on
                # an always-due schedule. Resume refuses until it is fixed.
                row.state = "paused"
                row.next_due_at = None
                row.paused_reason = f"auto-paused: cannot compute due times: {exc}"
                row.updated_at = now
                await session.commit()
                self._discard(repaired)
                self._count_repaired(repaired)
                self.metrics.inc("jobscheduler_schedules_auto_paused_total")
                return None

            # The conditional claim: advance next_due_at only if the schedule is still active and
            # still at the due time we read. state_lock already serialises this process's writers;
            # this makes the database itself refuse a claim on a schedule that was paused,
            # deleted or claimed by any other writer in between (no row locks in SQLite).
            advanced = await session.execute(
                update(Schedule)
                .where(
                    Schedule.id == schedule_id,
                    Schedule.state == "active",
                    Schedule.next_due_at == seen_due_at,
                )
                .values(next_due_at=next_due_at)
                .execution_options(synchronize_session=False)
            )
            if advanced.rowcount != 1:
                await session.rollback()
                log.warning(
                    "schedule=%s changed since it was read (paused, deleted or claimed); "
                    "claim abandoned",
                    schedule_id,
                )
                return None

            for i, d in enumerate(missed):
                reason = f"missed; coalesced into the occurrence due {latest.isoformat()}"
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
            late = f"late: {count} earlier occurrence(s) missed" if total else None
            claimed: Run | None = None
            if busy_run_id is not None:
                skip = f"previous run {busy_run_id} still running"
                session.add(
                    Run(
                        schedule_id=row.id,
                        due_at=latest,
                        attempt=1,
                        status="skipped",
                        reason=f"{skip}; {late}" if late else skip,
                    )
                )
            else:
                claimed = Run(
                    schedule_id=row.id,
                    due_at=latest,
                    attempt=1,
                    status="running",
                    reason=late,
                    claimed_at=now,
                )
                session.add(claimed)
            spec = self._spec(row)
            await session.commit()  # <-- the claim. Nothing has been spawned yet.

            # No await between the commit and the spawn.
            self._discard(repaired)
            self._count_repaired(repaired)
            if missed:
                self.metrics.inc("jobscheduler_runs_total", len(missed), status="missed")
            if claimed is None:
                self.metrics.inc("jobscheduler_runs_total", status="skipped")
                return None
            log.info("claimed run=%s schedule=%s due=%s", claimed.id, schedule_id, latest)
            self._spawn(claimed, spec, meter=True)
            return claimed.id

    def _count_repaired(self, run_ids: list[int]) -> None:
        if run_ids:
            self.metrics.inc("jobscheduler_runs_total", len(run_ids), status="interrupted")
            self.metrics.inc("jobscheduler_stuck_runs_closed_total", len(run_ids))

    def _discard(self, run_ids: list[int]) -> None:
        for run_id in run_ids:
            self._output.discard(run_id)

    def _spec(self, row: Schedule) -> ExecSpec:
        return ExecSpec(
            command=row.command,
            env=row.env,
            cwd=row.cwd,
            timeout_seconds=row.timeout_seconds or self._settings.default_timeout_seconds,
        )

    # -- execute ---------------------------------------------------------------------------

    def _spawn(self, run: Run, spec: ExecSpec, *, meter: bool) -> None:
        """`meter`: record the start delay (tick claims only; recovery re-runs are not metered)."""
        run_id = run.id
        task = asyncio.create_task(
            self._execute(run_id, run.due_at, spec, run.reason, meter), name=f"run-{run_id}"
        )
        self._tasks[run_id] = (run.schedule_id, task)
        task.add_done_callback(lambda _t: self._tasks.pop(run_id, None))

    async def _update_running(self, run_id: int, **values: object) -> None:
        # Guarded on status so a finished/recovered row is never overwritten.
        async with self._sessions() as session:
            await session.execute(
                update(Run).where(Run.id == run_id, Run.status == "running").values(**values)
            )
            await session.commit()

    async def _execute(
        self,
        run_id: int,
        due_at: datetime,
        spec: ExecSpec,
        claim_reason: str | None,
        meter: bool,
    ) -> None:
        try:
            async with self._sem:
                started = self._clock.now()  # replaced by the actual spawn time in on_start
                delay_ms: int | None = None

                async def on_start(pid: int) -> None:
                    nonlocal started, delay_ms
                    started = self._clock.now()  # process exists now
                    if meter:
                        delay = (started - due_at).total_seconds()
                        delay_ms = int(delay * 1000)
                        self.metrics.observe_start_delay(delay)
                    await self._update_running(
                        run_id, started_at=started, pid=pid, start_delay_ms=delay_ms
                    )
                    level = (
                        logging.WARNING
                        if delay_ms is not None
                        and delay_ms > self._settings.start_delay_warn_seconds * 1000
                        else logging.INFO
                    )
                    log.log(
                        level,
                        "started run=%s pid=%s due=%s start_delay_ms=%s",
                        run_id,
                        pid,
                        due_at.isoformat(),
                        delay_ms,
                    )

                stdout_path, stderr_path = self._output.paths(run_id)
                result = await execute(
                    spec,
                    stdout_path=stdout_path,
                    stderr_path=stderr_path,
                    output_limit=self._settings.output_limit_bytes,
                    on_start=on_start,
                )
                await self._update_running(
                    run_id,
                    status=result.status,
                    success=result.success,
                    started_at=started,
                    start_delay_ms=delay_ms,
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
                self._output.discard(run_id)  # tail is in the DB now
                self.metrics.inc("jobscheduler_runs_total", status=result.status)
                log.info(
                    "finished run=%s status=%s exit=%s", run_id, result.status, result.exit_code
                )
        except asyncio.CancelledError:
            # Row intentionally left 'running' (files kept): recovery re-runs it, or it was deleted.
            log.warning("run=%s cancelled; process group killed", run_id)
            raise
        except Exception:
            self.metrics.inc("jobscheduler_record_failures_total")
            # Row stays 'running' (files kept). It is repaired and re-run when the schedule's next
            # occurrence is due, or at the next start, whichever comes first (at-least-once).
            log.exception(
                "run=%s failed to execute/record; will be repaired at the schedule's next "
                "occurrence or next start",
                run_id,
            )
