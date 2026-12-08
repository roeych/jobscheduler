from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import APIRouter, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from sqlalchemy import func, select, text

from .clock import Clock
from .config import Settings
from .db import create_engine, create_sessionmaker, init_db
from .errors import AppError
from .instance_lock import InstanceLock, lock_path_for
from .models import Schedule
from .output import OutputStore
from .scheduler import Scheduler
from .schemas import (
    ExportDoc,
    ExportOut,
    ImportResult,
    RunOut,
    RunPage,
    ScheduleIn,
    ScheduleOut,
    SchedulePage,
)
from .service import OnConflict, ScheduleService

router = APIRouter(prefix="/api/v1")

Limit = Annotated[int, Query(ge=1, le=200)]


def _svc(request: Request) -> ScheduleService:
    return request.app.state.service


# NOTE: /schedules/export and /schedules/import are declared before /schedules/{id}.


@router.get("/schedules/export", response_model=ExportOut)
async def export_schedules(request: Request) -> ExportOut:
    return await _svc(request).export()


@router.post("/schedules/import", response_model=ImportResult)
async def import_schedules(
    doc: ExportDoc, request: Request, on_conflict: OnConflict = "fail"
) -> ImportResult:
    return await _svc(request).import_(doc, on_conflict)


@router.post("/schedules", response_model=ScheduleOut, status_code=201)
async def create_schedule(data: ScheduleIn, request: Request):
    return await _svc(request).create(data)


@router.get("/schedules", response_model=SchedulePage)
async def list_schedules(request: Request, limit: Limit = 50, cursor: str | None = None):
    items, nxt = await _svc(request).list(limit, cursor)
    return SchedulePage(items=items, next_cursor=nxt)  # type: ignore[arg-type]


@router.get("/schedules/{schedule_id}", response_model=ScheduleOut)
async def get_schedule(schedule_id: str, request: Request):
    return await _svc(request).get(schedule_id)


@router.post("/schedules/{schedule_id}/pause", response_model=ScheduleOut)
async def pause_schedule(schedule_id: str, request: Request):
    return await _svc(request).pause(schedule_id)


@router.post("/schedules/{schedule_id}/resume", response_model=ScheduleOut)
async def resume_schedule(schedule_id: str, request: Request):
    return await _svc(request).resume(schedule_id)


@router.delete("/schedules/{schedule_id}", status_code=204)
async def delete_schedule(schedule_id: str, request: Request) -> None:
    await _svc(request).delete(schedule_id)
    await request.app.state.scheduler.cancel_schedule(schedule_id)  # kill in-flight process


@router.get("/schedules/{schedule_id}/runs", response_model=RunPage)
async def list_runs(
    schedule_id: str,
    request: Request,
    limit: Limit = 50,
    cursor: str | None = None,
    status: str | None = None,
):
    items, nxt = await _svc(request).list_runs(schedule_id, limit, cursor, status)
    return RunPage(items=items, next_cursor=nxt)  # type: ignore[arg-type]


@router.get("/schedules/{schedule_id}/runs/{run_id}", response_model=RunOut)
async def get_run(schedule_id: str, run_id: int, request: Request):
    return await _svc(request).get_run(schedule_id, run_id)


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": {"code": code, "message": message}})


def create_app(
    settings: Settings | None = None,
    clock: Clock | None = None,
    *,
    start_scheduler: bool = True,
) -> FastAPI:
    """`start_scheduler=False` lets tests drive `app.state.scheduler.tick()` by hand."""
    settings = settings or Settings.from_env()
    clock = clock or Clock()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        lock_path = lock_path_for(settings.database_url)
        lock = InstanceLock(lock_path) if lock_path else None
        if lock:
            lock.acquire()  # raises AlreadyRunningError -> startup fails
        engine = create_engine(settings.database_url)
        await init_db(engine)
        sessions = create_sessionmaker(engine)
        app.state.engine = engine
        app.state.sessions = sessions
        app.state.settings = settings
        output = OutputStore(settings.resolved_output_dir(), settings.output_limit_bytes)
        service = ScheduleService(sessions, clock, output)
        scheduler = Scheduler(sessions, service, settings, clock, output)
        app.state.service = service
        app.state.scheduler = scheduler
        if start_scheduler:
            await scheduler.recover()  # before the loop: re-run interrupted work first
            scheduler.start()
        try:
            yield
        finally:
            await scheduler.stop(settings.shutdown_grace_seconds)
            await engine.dispose()
            if lock:
                lock.release()

    app = FastAPI(title="JobScheduler", lifespan=lifespan)
    app.include_router(router)

    @app.get("/healthz")
    async def healthz(request: Request):
        async with request.app.state.engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        if start_scheduler and not request.app.state.scheduler.alive:
            return _error(503, "scheduler_down", "scheduler loop is not running")
        return {"status": "ok"}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def metrics(request: Request) -> PlainTextResponse:
        """Prometheus text format."""
        scheduler: Scheduler = request.app.state.scheduler
        async with request.app.state.sessions() as session:
            rows = await session.execute(
                select(Schedule.state, func.count()).group_by(Schedule.state)
            )
            by_state = {state: count for state, count in rows}
        gauges = [
            (
                "jobscheduler_scheduler_up",
                "1 if the scheduler loop is running.",
                {},
                1 if scheduler.alive else 0,
            ),
            (
                "jobscheduler_runs_in_flight",
                "Runs executing or waiting for a slot.",
                {},
                scheduler.in_flight,
            ),
        ] + [
            ("jobscheduler_schedules", "Schedules by state.", {"state": st}, by_state.get(st, 0))
            for st in ("active", "paused")
        ]
        return PlainTextResponse(
            scheduler.metrics.render(gauges), media_type="text/plain; version=0.0.4"
        )

    @app.exception_handler(AppError)
    async def _app_error(_: Request, exc: AppError) -> JSONResponse:
        return _error(exc.status_code, exc.code, exc.message)

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        msg = "; ".join(
            f"{'.'.join(str(p) for p in e['loc'] if p != 'body')}: {e['msg']}" for e in exc.errors()
        )
        return _error(422, "validation_error", msg)

    return app
