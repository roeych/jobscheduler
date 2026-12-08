# JobScheduler

HTTP API + asyncio scheduler that runs registered shell commands on a cron expression or interval,
and records every run (when due, when started, duration, exit code, outcome, output tail).

Full specification and every decision: [`docs/SPEC.md`](docs/SPEC.md). Open test gaps: [`docs/TODO.md`](docs/TODO.md).

## Guarantee: at-least-once

Each due occurrence is **claimed** by committing a `running` run row (and advancing the schedule's
next due time) in one transaction **before** the process is spawned. If the service dies after that,
the next start marks the row `interrupted` and runs the same occurrence again as attempt 2 (at most 3
attempts). So:

- a due occurrence is never silently dropped while the service is up;
- work can run **twice** after a crash, but never silently: every attempt is a separate run row;
- **commands should be idempotent.** After a `kill -9` outside a container, the old child process is
  not cleaned up (we never signal a PID we can't prove is ours), so it may overlap with attempt 2.

Downtime: overdue occurrences are coalesced into one late run; the rest are recorded as `missed`.
Overlap: if the previous run of a schedule is still going, the occurrence is recorded as `skipped`.
Success is exit code 0; anything else (including timeout) is a failure and is not retried.

Output: jobs write to per-run files under `OUTPUT_DIR`; only the last 8 KiB per stream is read and
stored. `GET /schedules/{id}/runs/{run_id}` on a running run shows the live tail. If a run's result
cannot be saved (logged at ERROR), the schedule's next occurrence closes the stuck row as
`interrupted` (logged at WARNING) and runs normally; the stuck occurrence is not re-run.

## Run

```sh
docker compose up --build      # API on http://127.0.0.1:8000, data in the scheduler-data volume
```

Only one instance may use a database (an exclusive lock file next to it enforces this).
Commands run via `/bin/sh -c` inside the container; install any binaries jobs need in the `Dockerfile`.

| Env var | Default | |
|---|---|---|
| `DATABASE_URL` | `sqlite+aiosqlite:////data/scheduler.db` (container) | SQLAlchemy async URL |
| `MAX_CONCURRENT_RUNS` | 16 | global cap on running processes |
| `DEFAULT_TIMEOUT_SECONDS` | 3600 | when a schedule sets none |
| `OUTPUT_LIMIT_BYTES` | 8192 | tail kept per stream (stdout, stderr) |
| `OUTPUT_DIR` | `run-output/` next to the DB | per-run output files while a job runs |
| `SHUTDOWN_GRACE_SECONDS` | 30 | on SIGTERM, wait this long for in-flight runs |
| `START_DELAY_WARN_SECONDS` | 5 | log a start at WARNING when it is later than this after `due_at` |
| `HOST` / `PORT` / `LOG_LEVEL` | `127.0.0.1` / 8000 / INFO | (`HOST=0.0.0.0` in the image) |

**Security:** the API is unauthenticated and executes arbitrary commands by design (auth is out of
scope). Compose binds it to localhost only. `env` values and output tails are stored and returned in
plain text.

## API (`/api/v1`)

```sh
# create (exactly one of cron / interval_seconds)
curl -X POST localhost:8000/api/v1/schedules -H 'content-type: application/json' -d '{
  "name": "licence-check", "interval_seconds": 300, "command": "./check.sh",
  "timezone": "UTC", "env": {"LEVEL": "strict"}, "cwd": "/app", "timeout_seconds": 60}'
```

| Method & path | |
|---|---|
| `POST /schedules` | create (201; 409 duplicate name; 422 invalid) |
| `GET /schedules?limit=&cursor=` | list, by name |
| `GET /schedules/{id}` | read |
| `POST /schedules/{id}/pause` / `resume` | idempotent; resume never back-fills paused time |
| `DELETE /schedules/{id}` | delete with history; kills an in-flight run |
| `GET /schedules/{id}/runs?limit=&cursor=&status=` | history, newest first, `{items, next_cursor}` |
| `GET /schedules/{id}/runs/{run_id}` | one run |
| `GET /schedules/export` | `{"version": 1, "schedules": [...]}` |
| `POST /schedules/import?on_conflict=fail\|skip\|replace` | all-or-nothing, matched by name |
| `GET /healthz` | DB reachable and scheduler loop alive |
| `GET /metrics` | Prometheus text: schedules by state, runs in flight, run outcomes, failures, start-delay histogram |

Run statuses: `running`, `succeeded`, `failed`, `timed_out`, `interrupted`, `skipped`, `missed`.

Start delay: every run records `start_delay_ms` (from `due_at` until the process was spawned) and
`claimed_at`, so `claimed_at − due_at` is scheduler lag and `started_at − claimed_at` is time spent
waiting for a free slot (`MAX_CONCURRENT_RUNS`). Each start is logged with its delay. Only runs
claimed by the scheduler are metered; recovery re-runs after a restart have no `start_delay_ms`.

## Develop

```sh
python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'   # or: uv sync --extra dev
.venv/bin/ruff check . && .venv/bin/ruff format .
.venv/bin/pytest                                              # ~20 s
```

`tests/test_crash_recovery.py` is the guarantee test: it runs the real service, `SIGKILL`s it while
a job is executing, restarts it on the same database, and checks the job's own side effects against
the run history (attempt 1 `interrupted`, attempt 2 for the same occurrence `succeeded`, exactly two
executions, none unrecorded).
