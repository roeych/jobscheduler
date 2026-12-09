# JobScheduler

An HTTP API plus a scheduler that runs registered shell commands on a cron expression or an interval,
and records every run: when it was due, when it was claimed and started, how long it took, the exit
code, whether it worked, and the tail of its output.

**Guarantee: at-least-once.** Every occurrence the scheduler claims is executed to completion at least
once (up to 3 attempts if the service keeps dying). A run row is committed *before* its process is
spawned, so a crash can make a command run twice, but never without a record. Each job also leaves
a small status file (start and exit lines) and holds a lock on it while alive, so after a restart a
job that finished is recorded rather than re-run, and a job still running (on a plain host) is adopted
rather than started again. Commands should still be idempotent; `JOB_RUN_KEY` helps. The full argument, its exceptions and the decisions behind it are in
[`DESIGN.md`](DESIGN.md); the field-by-field spec is [`docs/SPEC.md`](docs/SPEC.md).

## Run it

```sh
docker compose up --build
```

The API is on `http://127.0.0.1:8000` (bound to localhost only: it is unauthenticated and runs
arbitrary commands). Data lives in the `scheduler-data` volume: the SQLite database, a lock file, and
`run-output/` for output and status files of runs in progress. Only one instance may use a database; a
second one refuses to start. Jobs run via `/bin/sh -c` inside the container, so any binary a job needs
must be installed in the `Dockerfile`. Compose sets `init: true`: a small init is PID 1, reaping
processes jobs leave behind, and if the service dies the container stops and its jobs with it.

Without Docker:

```sh
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'   # Python 3.12+; or: uv sync --extra dev
DATABASE_URL=sqlite+aiosqlite:///./scheduler.db .venv/bin/python -m jobscheduler   # 127.0.0.1:8000
```

| Env var | Default | |
|---|---|---|
| `DATABASE_URL` | `sqlite+aiosqlite:///./scheduler.db` (`/data/scheduler.db` in the image) | SQLAlchemy async URL |
| `MAX_CONCURRENT_RUNS` | 16 | global cap on running processes |
| `DEFAULT_TIMEOUT_SECONDS` | 3600 | when a schedule sets none; a timeout kills the process group |
| `OUTPUT_LIMIT_BYTES` | 8192 | output tail kept per stream (stdout, stderr) |
| `OUTPUT_DIR` | `run-output/` next to the DB | per-run output and status files while a job runs |
| `SHUTDOWN_GRACE_SECONDS` | 30 | on SIGTERM, how long in-flight runs get to finish and record; after that they are left running for the next start |
| `START_DELAY_WARN_SECONDS` | 5 | a start later than this after its due time is logged at WARNING |
| `HOST` / `PORT` / `LOG_LEVEL` | `127.0.0.1` / 8000 / INFO | (`HOST=0.0.0.0` in the image) |

There are no database migrations: after pulling a schema change, delete the local database.

### What a job sees

| | |
|---|---|
| `JOB_RUN_KEY` | `<schedule_id>:<due_at, UTC, YYYY-mm-ddTHH:MM:SSZ>`: one per occurrence, the same for every attempt. Use it to make a re-run after a crash a no-op. |
| `JOB_ATTEMPT` | 1, 2 or 3 |
| status file | `<OUTPUT_DIR>/<schedule_id>-<YYYYmmddTHHMMSSZ>-<attempt>.status`, written by the job's own shell: `start <local time> <pgid>` before the command, `exit <code>` after. The job holds an `flock` on it while any of its processes is alive. Jobs should leave it alone. |

After a restart, each run left `running` is decided by its status file: exit line → result recorded;
lock still held → adopted (watched until done, timeout still enforced); otherwise → `interrupted` and
re-run. On a plain Linux host, jobs outlive the service and are adopted; in the container they die
with it and are re-run.

## Run the tests

```sh
.venv/bin/pytest                                   # 66 tests, about 50 s
.venv/bin/pytest tests/test_crash_recovery.py      # just the kill and SIGTERM tests, about 25 s
.venv/bin/ruff check . && .venv/bin/ruff format --check .
```

| File | What it covers |
|---|---|
| `test_crash_recovery.py` | **The guarantee.** Starts the real service, `SIGKILL`s it while a job is executing, restarts it on the same database, and compares the job's own side effects (a marker file) with the run history. Container variant (the job dies too): attempt 1 `interrupted`, attempt 2 for the same `due_at` `succeeded` with its output, exactly two executions with the same `JOB_RUN_KEY`, both recorded. Host variant (the job survives): adopted and recorded as attempt 1, executed once. SIGTERM: a job within the grace is recorded by the stopping instance; one past it is left running, outlives the interpreter, and is adopted by the next start. Also: schedules survive a kill unchanged. |
| `test_adoption.py` | Restart recovery from the status file and lock: a running job adopted (schedule busy meanwhile) and its result recorded; a job that finished while the service was down recorded, not re-run; a dead job re-run; an adopted job that dies re-run; an adopted job's timeout (killed on Linux only after proving the process group is the job's); delete of an adopted run. |
| `test_scheduler.py` | Claims with a fake clock: one run per occurrence even with concurrent ticks; a schedule paused, deleted or claimed by another writer between read and write is refused by the database (conditional claim); missed occurrences coalesced (and the 100-row cap, exact for intervals, lower bound for cron); overlap skipped while a long run is going; startup recovery and the 3-attempt limit; a stuck run closed at the next occurrence (with its result from the status file, or `interrupted`); a schedule whose due time can't be computed auto-paused without blocking others; a claim failing at commit isolated to its schedule; start-delay metering, including time waiting for a slot; live output tail; `/metrics`; the real loop with a real clock; a second instance refused. |
| `test_executor.py` | Exit codes, output tail only (and not splitting UTF-8), output written to files, a background child not blocking completion, timeout killing the whole process group, bad `cwd`, cancellation killing the process (or leaving it running, for shutdown); status-file lines (also when the command calls `exit`), the job holding its lock while alive, including through a background child. |
| `test_api.py` | CRUD, validation (including a cron that never fires), pause/resume without back-fill, pagination stable while new runs arrive, export/import round trip, conflict modes and atomicity. |
| `test_triggers.py` | Fixed-rate intervals, cron in a timezone, validators. |

Known test gaps are listed in [`docs/TODO.md`](docs/TODO.md) (for example the DST fall-back hour, and
the Docker variant of SIGTERM shutdown, which is checked by hand only).

## API

Base path `/api/v1`. JSON in and out. Errors are `{"error": {"code": "...", "message": "..."}}`.

```sh
# create: exactly one of "cron" or "interval_seconds"
curl -X POST localhost:8000/api/v1/schedules -H 'content-type: application/json' -d '{
  "name": "nightly-tests", "cron": "0 2 * * *", "timezone": "Europe/Berlin",
  "command": "./run-tests.sh", "env": {"SUITE": "full"}, "cwd": "/app", "timeout_seconds": 5400}'

# run history, newest first
curl 'localhost:8000/api/v1/schedules/<id>/runs?limit=20'
```

| Method & path | |
|---|---|
| `POST /schedules` | create. 201; 409 duplicate name; 422 invalid (bad cron, unknown timezone, both/neither trigger, relative `cwd`, a cron that never fires) |
| `GET /schedules?limit=&cursor=` | list, ordered by name, `{items, next_cursor}` |
| `GET /schedules/{id}` | read. Includes `state`, `next_due_at`, and `paused_reason` when the scheduler paused it itself |
| `POST /schedules/{id}/pause` | idempotent; a run already in flight keeps going |
| `POST /schedules/{id}/resume` | idempotent; never back-fills paused time; 422 if the schedule still can't compute a due time |
| `DELETE /schedules/{id}` | 204; deletes its history and kills an in-flight run (an adopted one only if provably the job's) |
| `GET /schedules/{id}/runs?limit=&cursor=&status=` | history, newest first, cursor-paginated (stable while new runs arrive) |
| `GET /schedules/{id}/runs/{run_id}` | one run; for a `running` run, `stdout`/`stderr` are the live tail |
| `GET /schedules/export` | `{"version": 1, "schedules": [...]}`, by name, no ids or history |
| `POST /schedules/import?on_conflict=fail\|skip\|replace` | all-or-nothing, matched by name, every entry validated first |
| `GET /healthz` | 200 if the database answers and the scheduler loop is alive; 503 if the loop has stopped (an unreachable database currently gives a 500) |
| `GET /metrics` | Prometheus text: scheduler up, runs in flight, schedules by state, run outcomes, failure counters, start-delay histogram |

A run has `id`, `schedule_id`, `due_at`, `attempt`, `status`, `success`, `claimed_at`, `started_at`, `finished_at`,
`duration_ms`, `start_delay_ms`, `exit_code`, `pid`, `stdout`, `stderr`, `stdout_truncated`,
`stderr_truncated` and `reason`.

| Status | Meaning |
|---|---|
| `running` | claimed; executing or waiting for a free slot (`started_at` null) |
| `succeeded` | exit code 0 |
| `failed` | non-zero exit, killed by a signal, or could not be spawned (`exit_code` null, see `reason`) |
| `timed_out` | killed after `timeout_seconds`; counts as a failure |
| `interrupted` | the service stopped during the run and the job died without an exit line, or its result could not be saved; `reason` says which |
| `skipped` | due while the previous run was still going; `reason` names that run |
| `missed` | overdue after downtime and coalesced into one late run |

## Nice-to-haves

| | Status |
|---|---|
| Retries when a command fails, with backoff | **Not built.** Failures are recorded, not retried. Design below. |
| Output captured and readable through the API | Done: last 8 KiB per stream, live tail while running |
| `/healthz` and basic `/metrics` | Done |
| Chaos mode | **Not built.** Design below. |

## What I did not finish

In the order I would do them:

1. **Retries with backoff.** Per-schedule `retry: {max_retries, base_seconds, max_seconds}`. After a
   failed or timed-out attempt, write the next attempt for the same `due_at` as a `retry_pending` row with
   `retry_at = now + min(max_seconds, base_seconds · 2^(n−1))`, plus full jitter so a flapping
   dependency isn't hit by every schedule at once. The tick claims due `retry_pending` rows through the
   same `_claim()` path, so retries inherit claim-before-spawn and survive restarts. A pending retry
   counts as "busy" for overlap; when the next occurrence comes due, it supersedes a pending retry
   (marked `superseded`) so retries never build a backlog. Crash re-runs and failure retries would share
   the attempt counter.
2. **Chaos mode.** `CHAOS_SEED` and `CHAOS_CRASH_RATE` enable fault points that call `os._exit(137)`
   at the risky moments: after the claim commit but before the spawn, after the spawn before `started_at`
   is saved, and after the process exits before its result is saved. `CHAOS_FAIL_RATE` makes commands
   exit non-zero at random. A driver restarts the service in a loop for N minutes, then an invariant
   checker reads the database and the jobs' marker files: no duplicate `(schedule, due_at, attempt)`,
   every claimed occurrence ends in a terminal attempt or reached 3, every execution in a marker file has
   a run row, no `running` rows left once quiet. The kill test is one hand-written case of this; chaos
   mode would cover the windows it doesn't (between commit and spawn, and between exit and record).
3. **Cap output on disk.** Output files grow without limit while a job runs. Use `RLIMIT_FSIZE` on
   the child, or a watchdog that truncates the file to its tail.
4. **The remaining test gaps** in `docs/TODO.md`: the DST fall-back hour, `docker compose stop` end to
   end, and a dedicated test for a crash between claim commit and spawn.
5. **A systemd unit** for running on a host without containers, if jobs should die with the service
   there too (systemd kills the whole control group). Without it, jobs are adopted after a restart.
6. **`PATCH /schedules/{id}`.** Today a schedule is changed by import with `on_conflict=replace`.
7. **Migrations (Alembic)** and **history retention**, before this holds real data.
8. **Repair stuck runs sooner.** A stuck run on a paused or rarely-due schedule waits for its next
   due time or a restart; a periodic sweep would close it sooner.
