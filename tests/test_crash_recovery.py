"""The mandatory test: SIGKILL the service mid-run; the at-least-once guarantee still holds.

Real processes end to end: the service runs as `python -m jobscheduler` on a temp SQLite file,
is killed with SIGKILL (no shutdown hooks run) while a job is executing, and is restarted on the
same database. The job's own side effects (a marker file) are compared against the run history.

Two deployments, two outcomes:
- container: a service death stops the container and kills every job with it (reproduced here by
  SIGKILLing the job's process group too). Restart finds the lock free -> the occurrence re-runs.
- host: the job outlives the service. Restart finds it still holding its lock -> it is adopted and
  its result recorded; it is not run twice.

Plus graceful shutdown (SIGTERM) end to end: a job that finishes within the grace period is
recorded by the stopping instance; one that doesn't is left running, outlives the interpreter, and
is adopted by the next start.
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

from jobscheduler.output import lock_held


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
    def __init__(self, db: Path, log: Path, **extra_env: str) -> None:
        self.port = _free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        env = {
            **os.environ,
            "DATABASE_URL": f"sqlite+aiosqlite:///{db}",
            "PORT": str(self.port),
            "LOG_LEVEL": "INFO",
            **extra_env,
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

    def terminate(self, timeout: float) -> float:
        """SIGTERM (graceful shutdown); returns how long the process took to exit."""
        t0 = time.monotonic()
        self.proc.terminate()
        self.proc.wait(timeout)
        self._log.close()
        return time.monotonic() - t0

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


def _crash_mid_run(tmp_path, *, kill_job: bool):
    """Start a schedule, SIGKILL the service mid-run (and the job too, if `kill_job`), restart.

    Returns (restarted service, schedule id, the in-flight run as seen before the crash, pids).
    """
    db, log, marker = tmp_path / "scheduler.db", tmp_path / "service.log", tmp_path / "marker"
    command = (
        f'echo "start $$ $JOB_ATTEMPT $JOB_RUN_KEY" >> {marker}; echo before-crash; sleep 3; '
        f'echo "end $$" >> {marker}; echo job-output'
    )
    svc = Service(db, log)
    created = svc.api(
        "POST", "/schedules", json={"name": "crashy", "interval_seconds": 2, "command": command}
    )
    assert created.status_code == 201, created.text
    sid = created.json()["id"]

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
    pids = _starts(marker)
    assert len(pids) == 1, "exactly one start before the crash"
    [status_file] = (tmp_path / "run-output").glob("*-1.status")
    assert [line.split()[0] for line in status_file.read_text().splitlines()] == ["start"]
    if kill_job:  # what a container stop does; $$ is the job shell = its process group
        os.killpg(pids[0], signal.SIGKILL)

    # 3. Restart on the same database.
    return Service(db, log), sid, in_flight, pids


def _wait_for_runs(svc: Service, sid: str, done) -> list[dict]:
    def finished():
        items = svc.api("GET", f"/schedules/{sid}/runs").json()["items"]
        return items if done(items) else None

    return _wait_for(finished, 20, "the run history to settle")


def test_sigkill_mid_run_container_reruns_the_occurrence(tmp_path):
    marker = tmp_path / "marker"
    leftover_pids: list[int] = []
    svc = None
    try:
        svc, sid, in_flight, leftover_pids = _crash_mid_run(tmp_path, kill_job=True)
        items = _wait_for_runs(
            svc, sid, lambda it: any(r["attempt"] == 2 and r["status"] != "running" for r in it)
        )
    finally:
        if svc is not None:
            svc.stop()
        for pid in leftover_pids:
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
    assert first["stdout"] == "before-crash\n"  # interrupted attempt's output is kept
    assert second["stdout"] == "before-crash\njob-output\n"  # output captured for the retry
    assert not list((tmp_path / "run-output").iterdir())  # output files cleaned up
    assert second["reason"] == "re-run: attempt 1 was interrupted"

    # --- Nothing ran silently: every start in the marker maps to a recorded attempt.
    lines = [line.split() for line in marker.read_text().splitlines() if line.startswith("start")]
    assert [int(pid) for _, pid, _, _ in lines] == [first["pid"], second["pid"]]
    assert [attempt for _, _, attempt, _ in lines] == ["1", "2"]  # JOB_ATTEMPT
    assert lines[0][3] == lines[1][3]  # JOB_RUN_KEY: the same occurrence both times
    assert lines[0][3].startswith(f"{sid}:")

    # --- No other occurrence executed (paused before the crash); at most skipped rows.
    assert all(r["status"] == "skipped" for r in items if r["due_at"] != in_flight["due_at"])
    assert len({(r["due_at"], r["attempt"]) for r in items}) == len(items)


def test_sigkill_mid_run_host_adopts_the_surviving_job(tmp_path):
    marker = tmp_path / "marker"
    leftover_pids: list[int] = []
    svc = None
    try:
        svc, sid, in_flight, leftover_pids = _crash_mid_run(tmp_path, kill_job=False)
        items = _wait_for_runs(svc, sid, lambda it: all(r["status"] != "running" for r in it))
    finally:
        if svc is not None:
            svc.stop()
        for pid in leftover_pids:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(pid, signal.SIGKILL)

    # --- The job survived the crash, was adopted, and its result recorded: executed once.
    [run] = [r for r in items if r["due_at"] == in_flight["due_at"]]
    assert (run["id"], run["attempt"], run["status"]) == (in_flight["id"], 1, "succeeded")
    assert run["reason"] == (
        "adopted after restart: job still running; result taken from the job's status file"
    )
    assert run["stdout"] == "before-crash\njob-output\n"  # incl. output after the restart
    assert _starts(marker) == [run["pid"]]  # one execution, no second attempt
    assert "end" in marker.read_text()  # ran to completion
    assert not list((tmp_path / "run-output").iterdir())
    assert all(r["status"] == "skipped" for r in items if r["due_at"] != in_flight["due_at"])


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


def _start_one_run(tmp_path: Path, command: str) -> tuple[Service, str, dict]:
    """Service with a 1 s shutdown grace; one run of `command` in flight, schedule paused."""
    db, log, marker = tmp_path / "scheduler.db", tmp_path / "service.log", tmp_path / "marker"
    svc = Service(db, log, SHUTDOWN_GRACE_SECONDS="1")
    created = svc.api(
        "POST", "/schedules", json={"name": "graceful", "interval_seconds": 2, "command": command}
    )
    assert created.status_code == 201, created.text
    sid = created.json()["id"]
    _wait_for(lambda: _starts(marker), 15, "job start")
    assert svc.api("POST", f"/schedules/{sid}/pause").status_code == 200
    [in_flight] = [
        r
        for r in svc.api("GET", f"/schedules/{sid}/runs").json()["items"]
        if r["status"] == "running"
    ]
    return svc, sid, in_flight


def test_sigterm_job_within_grace_is_recorded_by_the_stopping_instance(tmp_path):
    marker = tmp_path / "marker"
    svc, sid, in_flight = _start_one_run(
        tmp_path, f'echo "start $$" >> {marker}; sleep 0.5; echo done'
    )
    svc.terminate(timeout=10)  # waits for the job (within the 1 s grace), records it, exits

    svc = Service(tmp_path / "scheduler.db", tmp_path / "service.log")
    try:
        items = svc.api("GET", f"/schedules/{sid}/runs").json()["items"]
    finally:
        svc.stop()
    [run] = [r for r in items if r["due_at"] == in_flight["due_at"]]
    assert (run["id"], run["attempt"], run["status"]) == (in_flight["id"], 1, "succeeded")
    assert run["stdout"] == "done\n"
    assert run["reason"] is None  # recorded normally: not recovered, not adopted
    assert not any(r["status"] == "running" for r in items)
    assert len(_starts(marker)) == 1
    assert not list((tmp_path / "run-output").iterdir())


def test_sigterm_job_past_grace_is_left_running_and_adopted(tmp_path):
    marker = tmp_path / "marker"
    svc, sid, in_flight = _start_one_run(
        tmp_path,
        f'echo "start $$" >> {marker}; sleep 4; echo "end $$" >> {marker}; echo job-output',
    )
    pids = _starts(marker)
    try:
        took = svc.terminate(timeout=15)
        assert took < 3.5, f"shutdown should take about the 1 s grace, took {took:.1f}s"

        # The interpreter is gone; the job is not: no "end" yet, and it still holds its lock.
        assert "end" not in marker.read_text()
        [status_file] = (tmp_path / "run-output").glob("*-1.status")
        assert lock_held(status_file)

        svc = Service(tmp_path / "scheduler.db", tmp_path / "service.log")  # no lock conflict
        items = _wait_for_runs(svc, sid, lambda it: all(r["status"] != "running" for r in it))
    finally:
        svc.stop()
        for pid in pids:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(pid, signal.SIGKILL)

    [run] = [r for r in items if r["due_at"] == in_flight["due_at"]]
    assert (run["id"], run["attempt"], run["status"]) == (in_flight["id"], 1, "succeeded")
    assert run["reason"] == (
        "adopted after restart: job still running; result taken from the job's status file"
    )
    assert run["stdout"] == "job-output\n"
    assert _starts(marker) == [run["pid"]]  # executed once
    assert "end" in marker.read_text()
    assert not list((tmp_path / "run-output").iterdir())
