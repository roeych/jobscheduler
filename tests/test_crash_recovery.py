"""The mandatory test: SIGKILL the service mid-run; the at-least-once guarantee still holds.

Real processes end to end: the service runs as `python -m jobscheduler` on a temp SQLite file,
is killed with SIGKILL (no shutdown hooks run) while a job is executing, and is restarted on the
same database. The job's own side effects (a marker file) are compared against the run history.
"""

from __future__ import annotations

import contextlib
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_for(predicate, timeout: float, what: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with contextlib.suppress(httpx.HTTPError):
            if result := predicate():
                return result
        time.sleep(0.1)
    raise AssertionError(f"timed out waiting for {what}")


class Service:
    def __init__(self, db: Path, log: Path) -> None:
        self.port = _free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        env = {
            **os.environ,
            "DATABASE_URL": f"sqlite+aiosqlite:///{db}",
            "PORT": str(self.port),
            "LOG_LEVEL": "INFO",
        }
        self._log = log.open("ab")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "jobscheduler"], env=env, stdout=self._log, stderr=self._log
        )
        _wait_for(lambda: httpx.get(f"{self.base}/healthz").status_code == 200, 15, "healthz")

    def api(self, method: str, path: str, **kw) -> httpx.Response:
        return httpx.request(method, f"{self.base}/api/v1{path}", timeout=5, **kw)

    def kill(self) -> None:
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(10)
        self._log.close()

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(40)
        self._log.close()


def _starts(marker: Path) -> list[int]:
    if not marker.exists():
        return []
    return [
        int(line.split()[1]) for line in marker.read_text().splitlines() if line.startswith("start")
    ]


def test_sigkill_mid_run_then_restart_reruns_the_occurrence(tmp_path):
    db, log, marker = tmp_path / "scheduler.db", tmp_path / "service.log", tmp_path / "marker"
    command = (
        f'echo "start $$" >> {marker}; echo before-crash; sleep 3; '
        f'echo "end $$" >> {marker}; echo job-output'
    )
    leftover_pids: list[int] = []

    svc = Service(db, log)
    try:
        created = svc.api(
            "POST", "/schedules", json={"name": "crashy", "interval_seconds": 2, "command": command}
        )
        assert created.status_code == 201, created.text
        schedule = created.json()
        sid = schedule["id"]

        # 1. The job has started executing (side effect observed) ...
        _wait_for(lambda: _starts(marker), 15, "first job start")
        # ... stop further occurrences so the history is about this one occurrence only.
        # Pause does not touch the in-flight run.
        assert svc.api("POST", f"/schedules/{sid}/pause").status_code == 200
        [in_flight] = [
            r
            for r in svc.api("GET", f"/schedules/{sid}/runs").json()["items"]
            if r["status"] == "running"
        ]
        assert in_flight["attempt"] == 1

        # 2. Kill the service mid-run. No shutdown hooks, no chance to record anything.
        svc.kill()
        leftover_pids = _starts(marker)  # the job's child may outlive the service (accepted)
        assert len(leftover_pids) == 1, "exactly one start before the crash"

        # 3. Restart on the same database.
        svc = Service(db, log)

        def finished_retry():
            items = svc.api("GET", f"/schedules/{sid}/runs").json()["items"]
            done = [r for r in items if r["attempt"] == 2 and r["status"] != "running"]
            return items if done else None

        items = _wait_for(finished_retry, 20, "attempt 2 to finish")
    finally:
        svc.stop()
        for pid in leftover_pids:  # the test (not the service) reaps the pre-crash child
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(pid, signal.SIGKILL)

    # --- The guarantee: the interrupted occurrence was run again, to completion, and recorded.
    runs_for_due = sorted(
        (r for r in items if r["due_at"] == in_flight["due_at"]), key=lambda r: r["attempt"]
    )
    assert [(r["attempt"], r["status"]) for r in runs_for_due] == [
        (1, "interrupted"),
        (2, "succeeded"),
    ]
    first, second = runs_for_due
    assert first["id"] == in_flight["id"] and first["success"] is False
    assert first["reason"] == "service stopped while running"
    assert second["exit_code"] == 0 and second["success"] is True
    # interrupted attempt's output is kept (tailed from its file at recovery). The pre-crash child
    # may still be writing when recovery reads it, so only the prefix is deterministic.
    assert first["stdout"].startswith("before-crash\n")
    assert second["stdout"] == "before-crash\njob-output\n"  # output captured for the retry
    assert not list((tmp_path / "run-output").iterdir())  # output files cleaned up
    assert second["reason"] == "re-run: attempt 1 was interrupted"

    # --- Nothing ran silently: every start in the marker maps to a recorded attempt.
    starts = _starts(marker)
    assert len(starts) == 2, starts  # attempt 1 (pre-crash) + attempt 2 (recovery), no more
    assert second["pid"] in starts and first["pid"] in starts

    # --- No other occurrence executed (paused before the crash); at most skipped rows.
    assert all(r["status"] == "skipped" for r in items if r["due_at"] != in_flight["due_at"])
    assert len({(r["due_at"], r["attempt"]) for r in items}) == len(items)


def test_schedule_survives_restart_unchanged(tmp_path):
    db, log = tmp_path / "scheduler.db", tmp_path / "service.log"
    svc = Service(db, log)
    try:
        body = {
            "name": "nightly",
            "cron": "0 2 * * *",
            "timezone": "Europe/Berlin",
            "command": "echo hi",
            "env": {"A": "1"},
            "cwd": "/tmp",
        }
        before = svc.api("POST", "/schedules", json=body).json()
        svc.kill()
        svc = Service(db, log)
        assert svc.api("GET", f"/schedules/{before['id']}").json() == before
    finally:
        svc.stop()
