from __future__ import annotations

import posixpath
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .triggers import validate_cron, validate_timezone


class ScheduleFields(BaseModel):
    """The user-facing fields of a schedule, without validation rules.

    Responses use this (not ScheduleIn) so a stored schedule that no longer validates (e.g. a cron
    that stopped resolving after a tz-data change) can still be read, listed and exported.
    """

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)
    cron: str | None = None
    interval_seconds: int | None = Field(default=None, ge=1)
    timezone: str = "UTC"
    command: str
    env: dict[str, str] | None = None
    cwd: str | None = None
    timeout_seconds: int | None = Field(default=None, ge=1)
    state: Literal["active", "paused"] = "active"


class ScheduleIn(ScheduleFields):
    """Create / import shape of a schedule: validated."""

    @field_validator("command")
    @classmethod
    def _command(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("command must not be blank")
        return v

    @field_validator("cron")
    @classmethod
    def _cron(cls, v: str | None) -> str | None:
        if v is not None and not validate_cron(v):
            raise ValueError(f"invalid cron expression: {v!r}")
        return v

    @field_validator("timezone")
    @classmethod
    def _tz(cls, v: str) -> str:
        if not validate_timezone(v):
            raise ValueError(f"unknown timezone: {v!r}")
        return v

    @field_validator("cwd")
    @classmethod
    def _cwd(cls, v: str | None) -> str | None:
        if v is not None and not posixpath.isabs(v):
            raise ValueError("cwd must be an absolute path")
        return v

    @model_validator(mode="after")
    def _one_trigger(self) -> ScheduleIn:
        if (self.cron is None) == (self.interval_seconds is None):
            raise ValueError("exactly one of 'cron' or 'interval_seconds' is required")
        return self


class ScheduleOut(ScheduleFields):
    model_config = ConfigDict(extra="forbid", from_attributes=True)

    id: str
    paused_reason: str | None = None
    next_due_at: datetime | None
    created_at: datetime
    updated_at: datetime


class SchedulePage(BaseModel):
    items: list[ScheduleOut]
    next_cursor: str | None


class RunOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    schedule_id: str
    due_at: datetime
    attempt: int
    status: str
    success: bool | None
    claimed_at: datetime | None
    started_at: datetime | None
    start_delay_ms: int | None
    finished_at: datetime | None
    duration_ms: int | None
    exit_code: int | None
    pid: int | None
    stdout: str | None
    stderr: str | None
    stdout_truncated: bool
    stderr_truncated: bool
    reason: str | None


class RunPage(BaseModel):
    items: list[RunOut]
    next_cursor: str | None


class ExportDoc(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: Literal[1]
    schedules: list[ScheduleIn]

    @model_validator(mode="after")
    def _unique_names(self) -> ExportDoc:
        names = [s.name for s in self.schedules]
        if len(names) != len(set(names)):
            raise ValueError("duplicate schedule names in document")
        return self


class ExportOut(BaseModel):
    """Export document as produced (not re-validated; importing it validates)."""

    version: Literal[1]
    schedules: list[ScheduleFields]


class ImportResult(BaseModel):
    created: int
    skipped: int
    replaced: int
