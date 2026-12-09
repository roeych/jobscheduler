from __future__ import annotations

import asyncio
import base64
import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Literal

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .clock import Clock
from .errors import ConflictError, NotFoundError, ValidationFailed
from .models import Run, Schedule
from .output import OutputStore
from .schemas import ExportDoc, ExportOut, ImportResult, ScheduleFields, ScheduleIn
from .triggers import next_due

OnConflict = Literal["fail", "skip", "replace"]

MAX_LIMIT = 200


def _encode(value: str | int) -> str:
    return base64.urlsafe_b64encode(str(value).encode()).decode()


def _decode(cursor: str) -> str:
    try:
        return base64.urlsafe_b64decode(cursor.encode()).decode()
    except Exception as exc:  # noqa: BLE001
        raise ValidationFailed("invalid cursor") from exc


def _clamp(limit: int) -> int:
    return max(1, min(limit, MAX_LIMIT))


class ScheduleService:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        clock: Clock,
        output: OutputStore | None = None,
    ) -> None:
        self._sessions = sessions
        self._clock = clock
        self._output = output
        # Serialises schedule mutations with the scheduler's claim step (step 5).
        self.state_lock = asyncio.Lock()
        # Set whenever the due-time picture may have changed; the scheduler loop waits on it.
        self.wake = asyncio.Event()

    # -- helpers ---------------------------------------------------------------------------

    def _apply(self, row: Schedule, data: ScheduleIn) -> None:
        """Copy user fields onto `row` and (re)compute its due time from now."""
        now = self._clock.now()
        row.name = data.name
        row.cron = data.cron
        row.interval_seconds = data.interval_seconds
        row.timezone = data.timezone
        row.command = data.command
        row.env = data.env
        row.cwd = data.cwd
        row.timeout_seconds = data.timeout_seconds
        row.state = data.state
        row.paused_reason = None
        row.anchor_at = now
        row.updated_at = now
        row.next_due_at = self._compute_next(row, now) if row.state == "active" else None

    @staticmethod
    def _compute_next(row: Schedule, after: datetime) -> datetime:
        return next_due(
            cron=row.cron,
            interval_seconds=row.interval_seconds,
            timezone=row.timezone,
            anchor_at=row.anchor_at,
            after=after,
        )

    async def _get(self, session: AsyncSession, schedule_id: str) -> Schedule:
        row = await session.get(Schedule, schedule_id)
        if row is None:
            raise NotFoundError(f"schedule {schedule_id} not found")
        return row

    # -- CRUD ------------------------------------------------------------------------------

    async def create(self, data: ScheduleIn) -> Schedule:
        async with self.state_lock, self._sessions() as session:
            now = self._clock.now()
            row = Schedule(id=str(uuid.uuid4()), created_at=now)
            self._apply(row, data)
            session.add(row)
            try:
                await session.commit()
            except IntegrityError as exc:
                raise ConflictError(f"schedule named {data.name!r} already exists") from exc
        self.wake.set()
        return row

    async def get(self, schedule_id: str) -> Schedule:
        async with self._sessions() as session:
            return await self._get(session, schedule_id)

    async def list(self, limit: int, cursor: str | None) -> tuple[Sequence[Schedule], str | None]:
        limit = _clamp(limit)
        stmt = select(Schedule).order_by(Schedule.name).limit(limit + 1)
        if cursor:
            stmt = stmt.where(Schedule.name > _decode(cursor))
        async with self._sessions() as session:
            rows = list((await session.scalars(stmt)).all())
        next_cursor = _encode(rows[limit - 1].name) if len(rows) > limit else None
        return rows[:limit], next_cursor

    async def pause(self, schedule_id: str) -> Schedule:
        async with self.state_lock, self._sessions() as session:
            row = await self._get(session, schedule_id)
            if row.state != "paused":
                row.state = "paused"
                row.paused_reason = None
                row.next_due_at = None
                row.updated_at = self._clock.now()
                await session.commit()
        self.wake.set()
        return row

    async def resume(self, schedule_id: str) -> Schedule:
        async with self.state_lock, self._sessions() as session:
            row = await self._get(session, schedule_id)
            if row.state != "active":
                now = self._clock.now()
                row.anchor_at = now  # paused time is never back-filled
                try:
                    row.next_due_at = self._compute_next(row, now)
                except Exception as exc:  # e.g. auto-paused schedule that is still broken
                    raise ValidationFailed(
                        f"cannot resume: next due time cannot be computed ({exc}); "
                        "replace the schedule (import with on_conflict=replace) or delete it"
                    ) from exc
                row.state = "active"
                row.paused_reason = None
                row.updated_at = now
                await session.commit()
        self.wake.set()
        return row

    async def delete(self, schedule_id: str) -> None:
        async with self.state_lock, self._sessions() as session:
            row = await self._get(session, schedule_id)
            await session.delete(row)
            await session.commit()
        self.wake.set()

    # -- runs ------------------------------------------------------------------------------

    async def list_runs(
        self, schedule_id: str, limit: int, cursor: str | None, status: str | None
    ) -> tuple[Sequence[Run], str | None]:
        limit = _clamp(limit)
        stmt = (
            select(Run)
            .where(Run.schedule_id == schedule_id)
            .order_by(Run.id.desc())
            .limit(limit + 1)
        )
        if status:
            stmt = stmt.where(Run.status == status)
        if cursor:
            try:
                before = int(_decode(cursor))
                if not 0 < before < 2**63:  # SQLite INTEGER is 64-bit; larger fails at query time
                    raise ValueError(before)
            except ValueError as exc:
                raise ValidationFailed("invalid cursor") from exc
            stmt = stmt.where(Run.id < before)
        async with self._sessions() as session:
            await self._get(session, schedule_id)
            rows = list((await session.scalars(stmt)).all())
        next_cursor = _encode(rows[limit - 1].id) if len(rows) > limit else None
        return rows[:limit], next_cursor

    async def get_run(self, schedule_id: str, run_id: int) -> Run:
        async with self._sessions() as session:
            run = await session.get(Run, run_id)
        if run is None or run.schedule_id != schedule_id:
            raise NotFoundError(f"run {run_id} not found for schedule {schedule_id}")
        if run.status == "running" and self._output is not None and self._output.exists(run.id):
            # Live tail, read from the run's output files on demand (not persisted).
            out, err = self._output.tail(run.id)
            run.stdout, run.stdout_truncated = out.text, out.truncated
            run.stderr, run.stderr_truncated = err.text, err.truncated
        return run

    # -- export / import -------------------------------------------------------------------

    async def export(self) -> ExportOut:
        async with self._sessions() as session:
            rows = (await session.scalars(select(Schedule).order_by(Schedule.name))).all()
        return ExportOut(
            version=1,
            schedules=[
                ScheduleFields(
                    name=r.name,
                    cron=r.cron,
                    interval_seconds=r.interval_seconds,
                    timezone=r.timezone,
                    command=r.command,
                    env=r.env,
                    cwd=r.cwd,
                    timeout_seconds=r.timeout_seconds,
                    state=r.state,  # type: ignore[arg-type]
                )
                for r in rows
            ],
        )

    async def import_(self, doc: ExportDoc, on_conflict: OnConflict) -> ImportResult:
        """All-or-nothing: one transaction; `fail` aborts before writing anything."""
        created = skipped = replaced = 0
        async with self.state_lock, self._sessions() as session:
            names = [s.name for s in doc.schedules]
            existing = {
                r.name: r
                for r in (
                    await session.scalars(select(Schedule).where(Schedule.name.in_(names)))
                ).all()
            }
            if existing and on_conflict == "fail":
                raise ConflictError(f"schedules already exist: {sorted(existing)}")
            for item in doc.schedules:
                row = existing.get(item.name)
                if row is None:
                    row = Schedule(id=str(uuid.uuid4()), created_at=self._clock.now())
                    self._apply(row, item)
                    session.add(row)
                    created += 1
                elif on_conflict == "skip":
                    skipped += 1
                else:
                    self._apply(row, item)
                    replaced += 1
            await session.commit()
        self.wake.set()
        return ImportResult(created=created, skipped=skipped, replaced=replaced)
