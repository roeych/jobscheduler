"""The scheduler loop: claims due occurrences atomically, then executes them.

Core invariant (at-least-once): a Run row with status 'running' is COMMITTED, together with
advancing the schedule's next_due_at, BEFORE the process is spawned. If the service dies at any
point after that commit, the row is still 'running' and startup recovery re-runs it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .clock import Clock
from .config import Settings
from .executor import ExecSpec, execute, kill_group
from .metrics import Metrics
from .models import Run, Schedule
from .output import OutputStore, group_holds_file, lock_held, read_status, tail_file
from .service import ScheduleService
from .triggers import latest_cron_at_or_before, next_due

log = logging.getLogger(__name__)

MAX_IDLE_SECONDS = 30.0  # safety re-check even if nothing wakes us
CLAIM_RETRY_SECONDS = 1.0  # back-off after a failed claim (it stays due; don't spin)
MISSED_ROW_CAP = 100
MAX_ATTEMPTS = 3  # per occurrence; only crash/shutdown interruptions cause another attempt
ADOPT_POLL_SECONDS = 1.0  # how often an adopted job's lock is re-checked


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
        """Stop claiming; let in-flight runs finish for `grace_seconds`, then stop waiting.

        Jobs still running then are NOT killed: their rows stay 'running' and the next start adopts
        them through their status-file lock (see recover). In a container the jobs die anyway when
        the container stops; the next start then finds the lock free and re-runs them.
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
        """Kill in-flight (and adopted) runs of a (deleted) schedule."""
        tasks = [t for sid, t in self._tasks.values() if sid == schedule_id]
        ids = [rid for rid, (sid, _) in self._tasks.items() if sid == schedule_id]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for rid in ids:
            self._output.discard(rid)
        self._output.discard_schedule_statuses(schedule_id)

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

    async def _close_abandoned(
        self, session: AsyncSession, run: Run, now: datetime, *, context: str, retry: bool
    ) -> tuple[Run | None, str]:
        """Close a 'running' row nobody is executing any more. Returns (next attempt, status).

        `context` is "restart" (startup recovery, lock found free), "adopted" (an adopted job's
        lock was released) or "stuck" (result never recorded while the service kept running).
        The job's own status file decides what happened:
        - exit line   -> the command finished: record that result; never re-run it;
        - start only  -> it died mid-run (its lock is free, so no process of it is left);
        - no start    -> the command never started.
        The last two become 'interrupted' and, with `retry` and below MAX_ATTEMPTS, get the next
        attempt for the same due_at. Output tails are kept. The caller commits, then discards the
        files and spawns the returned attempt -- the same claim-before-spawn rule.
        """
        out, err = self._output.tail(run.id)
        if self._output.exists(run.id):
            run.stdout, run.stdout_truncated = out.text, out.truncated
            run.stderr, run.stderr_truncated = err.text, err.truncated
        job = read_status(self._output.status_path(run.schedule_id, run.due_at, run.attempt))
        started = job is not None and job.started_at is not None

        if job is not None and job.exit_code is not None:
            code = job.exit_code
            run.status = "succeeded" if code == 0 else "failed"
            run.success = code == 0
            run.exit_code = code
            run.started_at = run.started_at or job.started_at
            run.finished_at = job.finished_at or now
            if run.started_at is not None:
                elapsed = (run.finished_at - run.started_at).total_seconds()
                run.duration_ms = max(0, int(elapsed * 1000))
            note = {
                "restart": "service stopped before the result was saved; ",
                "adopted": "",  # the row already says "adopted after restart: ..."
                "stuck": "result was not recorded; closed at next occurrence; ",
            }[context] + "result taken from the job's status file"
            run.reason = f"{run.reason}; {note}" if run.reason else note
            return None, run.status

        run.status = "interrupted"
        run.success = False
        run.finished_at = now
        if context == "restart":
            note = (
                "service stopped while running"
                if started
                else "service stopped before the command started"
            )
        elif context == "adopted":
            note = "job ended without writing its exit line"
        else:
            note = "result was not recorded; closed at next occurrence, not re-run"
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
        return next_attempt, "interrupted"

    async def recover(self) -> list[int]:
        """Run once at startup, before the loop. Returns the run ids of re-started attempts.

        Every 'running' row was left by a previous instance (only one can exist: instance lock).
        Its job's status file and lock decide:
        - lock held, no exit line -> the job outlived the service: ADOPT it (row stays 'running';
          a watcher records the result when the lock is released, or times it out);
        - otherwise -> _close_abandoned: a finished job's result is recorded; a dead or never
          started one is marked 'interrupted' and, below MAX_ATTEMPTS, a new attempt for the same
          due_at is claimed in the same transaction (then spawned) -- the at-least-once path.
        """
        now = self._clock.now()
        claimed: list[tuple[Run, ExecSpec]] = []
        adopted: list[tuple[Run, ExecSpec, Path]] = []
        outcomes: Counter[str] = Counter()
        async with self._service.state_lock, self._sessions() as session:
            stale = (
                await session.scalars(select(Run).where(Run.status == "running").order_by(Run.id))
            ).all()
            for run in stale:
                path = self._output.status_path(run.schedule_id, run.due_at, run.attempt)
                job = read_status(path)
                if job is not None and job.exit_code is None and lock_held(path):
                    note = "adopted after restart: job still running"
                    run.reason = f"{run.reason}; {note}" if run.reason else note
                    run.started_at = run.started_at or job.started_at
                    schedule = await session.get(Schedule, run.schedule_id)
                    assert schedule is not None  # FK cascade guarantees it
                    adopted.append((run, self._spec(schedule), path))
                    continue
                retry, status = await self._close_abandoned(
                    session, run, now, context="restart", retry=True
                )
                outcomes[status] += 1
                if retry is not None:
                    schedule = await session.get(Schedule, run.schedule_id)
                    assert schedule is not None  # FK cascade guarantees it
                    claimed.append((retry, self._spec(schedule)))
            await session.commit()
        # Clears files of closed runs and deleted schedules; adopted jobs are still writing theirs.
        keep = {p for run, _, path in adopted for p in (*self._output.paths(run.id), path)}
        self._output.wipe(keep)
        for status, n in outcomes.items():
            self.metrics.inc("jobscheduler_runs_total", n, status=status)
        self.metrics.inc("jobscheduler_recovered_runs_total", len(claimed))
        self.metrics.inc("jobscheduler_adopted_runs_total", len(adopted))
        for run, spec, path in adopted:
            log.warning("adopted run=%s due=%s attempt=%s", run.id, run.due_at, run.attempt)
            self._watch(run, spec, path)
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
            repaired: list[tuple[Run, str]] = []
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
                # (logged when it happened). Close it -- with its real result if its status file
                # has one, else as interrupted -- and carry on with the current occurrence. The
                # stuck occurrence is NOT re-run (decision, see SPEC §10).
                _, closed_as = await self._close_abandoned(
                    session, run, now, context="stuck", retry=False
                )
                log.warning(
                    "closing stuck run=%s schedule=%s as %s (result was never recorded); "
                    "continuing with the current occurrence",
                    run.id,
                    schedule_id,
                    closed_as,
                )
                repaired.append((run, closed_as))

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

    def _count_repaired(self, repaired: list[tuple[Run, str]]) -> None:
        for _, status in repaired:
            self.metrics.inc("jobscheduler_runs_total", status=status)
        self.metrics.inc("jobscheduler_stuck_runs_closed_total", len(repaired))

    def _discard(self, repaired: list[tuple[Run, str]]) -> None:
        for run, _ in repaired:
            self._output.discard(run.id)
            self._output.discard_status(
                self._output.status_path(run.schedule_id, run.due_at, run.attempt)
            )

    def _spec(self, row: Schedule) -> ExecSpec:
        return ExecSpec(
            command=row.command,
            env=row.env,
            cwd=row.cwd,
            timeout_seconds=row.timeout_seconds or self._settings.default_timeout_seconds,
        )

    # -- execute ---------------------------------------------------------------------------

    def _spawn(self, run: Run, spec: ExecSpec, *, meter: bool) -> None:
        """`meter`: record the start delay (tick claims only; recovery re-runs are not metered).

        The job gets JOB_RUN_KEY (one per occurrence, the same for every attempt, so a job can
        de-duplicate a re-run) and JOB_ATTEMPT. Ours win over a schedule's own env of that name.
        """
        run_id = run.id
        due = run.due_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        spec = dataclasses.replace(
            spec,
            env={
                **(spec.env or {}),
                "JOB_RUN_KEY": f"{run.schedule_id}:{due}",
                "JOB_ATTEMPT": str(run.attempt),
            },
        )
        status_path = self._output.status_path(run.schedule_id, run.due_at, run.attempt)
        task = asyncio.create_task(
            self._execute(run_id, run.due_at, spec, run.reason, meter, status_path),
            name=f"run-{run_id}",
        )
        self._tasks[run_id] = (run.schedule_id, task)
        task.add_done_callback(lambda _t: self._tasks.pop(run_id, None))

    def _watch(self, run: Run, spec: ExecSpec, status_path: Path) -> None:
        """Track an adopted job like an in-flight run: the schedule counts as busy, and deleting
        the schedule stops it."""
        run_id = run.id
        task = asyncio.create_task(
            self._watch_adopted(run_id, run.started_at, spec, status_path), name=f"adopted-{run_id}"
        )
        self._tasks[run_id] = (run.schedule_id, task)
        task.add_done_callback(lambda _t: self._tasks.pop(run_id, None))

    async def _watch_adopted(
        self, run_id: int, started_at: datetime | None, spec: ExecSpec, status_path: Path
    ) -> None:
        """Wait for an adopted job's lock to be released, enforcing its timeout meanwhile."""
        job = read_status(status_path)
        pgid = job.pgid if job is not None else None
        deadline = None
        if spec.timeout_seconds is not None:
            deadline = (started_at or self._clock.now()) + timedelta(seconds=spec.timeout_seconds)
        try:
            while lock_held(status_path):
                if deadline is not None and self._clock.now() >= deadline:
                    await self._time_out_adopted(run_id, pgid, spec, status_path)
                    return
                await asyncio.sleep(ADOPT_POLL_SECONDS)
            await self._finish_adopted(run_id)
        except asyncio.CancelledError:
            if not self._stopping:  # schedule deleted: stop the job, as for any in-flight run
                self._kill_adopted(run_id, pgid, status_path)
            raise
        except Exception:
            self.metrics.inc("jobscheduler_record_failures_total")
            log.exception("adopted run=%s: failed to record; repaired at next occurrence", run_id)

    def _kill_adopted(self, run_id: int, pgid: int | None, status_path: Path) -> str:
        """Kill an adopted job's process group only if it is provably still the job's."""
        if pgid is None:
            return "process group unknown; not killed"
        proof = group_holds_file(pgid, status_path)
        if proof is True and lock_held(status_path):
            kill_group(pgid)
            log.warning("adopted run=%s: killed process group %s", run_id, pgid)
            return "group killed"
        if proof is None:
            return "cannot prove the process group is the job's on this OS; not killed"
        return "job's process group no longer holds its lock; not killed"

    async def _time_out_adopted(
        self, run_id: int, pgid: int | None, spec: ExecSpec, status_path: Path
    ) -> None:
        killed = self._kill_adopted(run_id, pgid, status_path)
        stdout_path, stderr_path = self._output.paths(run_id)
        limit = self._settings.output_limit_bytes
        out, err = tail_file(stdout_path, limit), tail_file(stderr_path, limit)
        note = f"timed out after {spec.timeout_seconds}s; {killed}"
        async with self._service.state_lock, self._sessions() as session:
            run = await session.get(Run, run_id)
            if run is None or run.status != "running":
                return  # deleted with its schedule, or already closed
            run.status, run.success, run.finished_at = "timed_out", False, self._clock.now()
            run.stdout, run.stdout_truncated = out.text, out.truncated
            run.stderr, run.stderr_truncated = err.text, err.truncated
            run.reason = f"{run.reason}; {note}" if run.reason else note
            await session.commit()
        self._output.discard(run_id)
        self._output.discard_status(status_path)
        self.metrics.inc("jobscheduler_runs_total", status="timed_out")
        log.warning("adopted run=%s timed out (%s)", run_id, killed)

    async def _finish_adopted(self, run_id: int) -> None:
        """The lock was released: record the result, or re-run if the job died without one."""
        retry_spec: tuple[Run, ExecSpec] | None = None
        async with self._service.state_lock, self._sessions() as session:
            run = await session.get(Run, run_id)
            if run is None or run.status != "running":
                return  # deleted with its schedule, or already closed
            path = self._output.status_path(run.schedule_id, run.due_at, run.attempt)
            retry, status = await self._close_abandoned(
                session, run, self._clock.now(), context="adopted", retry=True
            )
            if retry is not None:
                schedule = await session.get(Schedule, run.schedule_id)
                assert schedule is not None
                retry_spec = (retry, self._spec(schedule))
            await session.commit()
        self._output.discard(run_id)
        self._output.discard_status(path)
        self.metrics.inc("jobscheduler_runs_total", status=status)
        log.info("adopted run=%s finished: %s", run_id, status)
        if retry_spec is not None:
            self.metrics.inc("jobscheduler_recovered_runs_total")
            self._spawn(*retry_spec, meter=False)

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
        status_path: Path,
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
                    status_path=status_path,
                    on_start=on_start,
                    kill_on_cancel=lambda: not self._stopping,  # shutdown leaves jobs running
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
                self._output.discard_status(status_path)
                self.metrics.inc("jobscheduler_runs_total", status=result.status)
                log.info(
                    "finished run=%s status=%s exit=%s", run_id, result.status, result.exit_code
                )
        except asyncio.CancelledError:
            # Row intentionally left 'running' (files kept). Shutdown: the job is left running and
            # the next start adopts it (or re-runs it if it died). Delete: the job was killed.
            log.warning(
                "run=%s cancelled; %s",
                run_id,
                "job left running for the next start" if self._stopping else "process group killed",
            )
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
