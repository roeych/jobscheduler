"""All reading and writing of Schedule and Run rows. No ORM statements outside this module.

One unit of work is one session and one transaction:

    async with store() as repo:
        row = await repo.schedules.get(schedule_id)
        row.state = "paused"            # loaded entities are tracked; plain attribute writes
        await repo.commit()

`repo.schedules` and `repo.runs` share that transaction, which the claim depends on: the run rows
and the advanced `next_due_at` commit together or not at all. Leaving the block without
`commit()` rolls back.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime

from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .models import Run, Schedule


class ConstraintViolation(Exception):
    """A commit broke a database constraint (e.g. a duplicate schedule name)."""


class ScheduleRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get(self, schedule_id: str) -> Schedule | None:
        return await self._s.get(Schedule, schedule_id)

    def add(self, row: Schedule) -> None:
        self._s.add(row)

    async def delete(self, row: Schedule) -> None:
        await self._s.delete(row)  # runs go with it (FK ON DELETE CASCADE)

    async def page_by_name(self, after: str | None, limit: int) -> list[Schedule]:
        """Up to `limit` schedules ordered by name, starting after the name `after`."""
        stmt = select(Schedule).order_by(Schedule.name).limit(limit)
        if after is not None:
            stmt = stmt.where(Schedule.name > after)
        return list((await self._s.scalars(stmt)).all())

    async def all_by_name(self) -> Sequence[Schedule]:
        return (await self._s.scalars(select(Schedule).order_by(Schedule.name))).all()

    async def by_names(self, names: Sequence[str]) -> dict[str, Schedule]:
        rows = await self._s.scalars(select(Schedule).where(Schedule.name.in_(names)))
        return {r.name: r for r in rows}

    async def due_ids(self, now: datetime) -> Sequence[str]:
        """Ids of active schedules due at `now`, most overdue first."""
        return (
            await self._s.scalars(
                select(Schedule.id)
                .where(Schedule.state == "active", Schedule.next_due_at <= now)
                .order_by(Schedule.next_due_at)
            )
        ).all()

    async def earliest_next_due(self) -> datetime | None:
        """The soonest `next_due_at` of an active schedule (aware UTC), or None."""
        nxt = await self._s.scalar(
            select(func.min(Schedule.next_due_at)).where(Schedule.state == "active")
        )
        if nxt is None:
            return None
        # SQLite's MIN() bypasses the column type: normalise to an aware UTC datetime.
        if isinstance(nxt, str):
            nxt = datetime.fromisoformat(nxt)
        return nxt if nxt.tzinfo is not None else nxt.replace(tzinfo=UTC)

    async def count_by_state(self) -> dict[str, int]:
        rows = await self._s.execute(select(Schedule.state, func.count()).group_by(Schedule.state))
        return {state: count for state, count in rows}

    async def advance_if_unchanged(self, schedule_id: str, seen: datetime, new: datetime) -> bool:
        """The conditional claim: move `next_due_at` from `seen` to `new` only if the schedule is
        still active and still at `seen`. False if anyone changed it since it was read."""
        result = await self._s.execute(
            update(Schedule)
            .where(
                Schedule.id == schedule_id,
                Schedule.state == "active",
                Schedule.next_due_at == seen,
            )
            .values(next_due_at=new)
            .execution_options(synchronize_session=False)
        )
        return result.rowcount == 1


class RunRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._s = session

    async def get(self, run_id: int) -> Run | None:
        return await self._s.get(Run, run_id)

    def add(self, run: Run) -> None:
        self._s.add(run)

    async def page_for_schedule(
        self, schedule_id: str, *, before_id: int | None, status: str | None, limit: int
    ) -> list[Run]:
        """Up to `limit` runs of a schedule, newest (highest id) first, older than `before_id`."""
        stmt = (
            select(Run).where(Run.schedule_id == schedule_id).order_by(Run.id.desc()).limit(limit)
        )
        if status:
            stmt = stmt.where(Run.status == status)
        if before_id is not None:
            stmt = stmt.where(Run.id < before_id)
        return list((await self._s.scalars(stmt)).all())

    async def running(self) -> Sequence[Run]:
        """Every run in state 'running', oldest first."""
        return (
            await self._s.scalars(select(Run).where(Run.status == "running").order_by(Run.id))
        ).all()

    async def running_for(self, schedule_id: str) -> Sequence[Run]:
        return (
            await self._s.scalars(
                select(Run).where(Run.schedule_id == schedule_id, Run.status == "running")
            )
        ).all()

    async def update_if_running(self, run_id: int, **values: object) -> None:
        """Write `values` only while the run is still 'running', so a row that recovery or repair
        already closed is never overwritten."""
        await self._s.execute(
            update(Run).where(Run.id == run_id, Run.status == "running").values(**values)
        )


class Repository:
    """One unit of work: both repositories on one session (one transaction)."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.schedules = ScheduleRepository(session)
        self.runs = RunRepository(session)

    async def commit(self) -> None:
        """Raises ConstraintViolation (after rolling back) if a constraint is broken."""
        try:
            await self._session.commit()
        except IntegrityError as exc:
            await self._session.rollback()
            raise ConstraintViolation(str(exc.orig)) from exc

    async def rollback(self) -> None:
        await self._session.rollback()


class Store:
    """Hands out units of work. The only owner of the session factory."""

    def __init__(self, engine: AsyncEngine, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._engine = engine
        self._sessions = sessions

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[Repository]:
        async with self._sessions() as session:
            yield Repository(session)

    async def ping(self) -> None:
        """Raises if the database does not answer."""
        async with self._engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
