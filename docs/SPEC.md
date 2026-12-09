# JobScheduler — Final Specification (v1)

Status: agreed in discussion; basis for design and build plan.
Budget: working code in ~3–4 hours, so every decision favours the smallest correct option.

## 1. Purpose

An HTTP API plus an in-process scheduler that runs registered commands when due, and keeps a durable,
queryable record proving each run happened (when due, when started, how long, exit code, outcome).

## 2. Delivery guarantee: AT-LEAST-ONCE

**Statement.** For every occurrence (schedule, due_at) that the service is running to observe, the command is
started at least once. It is started more than once only when a previous attempt was *interrupted by a service
crash/kill*, and that duplicate is never silent: it is recorded as a separate attempt.

**Why this is justifiable.** The run row is committed to the DB (status `running`) *before* the process is
spawned, in the same transaction that advances the schedule's `next_due_at`. Therefore:
- Crash before commit: nothing was started, `next_due_at` unchanged, occurrence is picked up again. Run count 1.
- Crash after commit, before/during execution: a `running` row with no live owner exists. On startup the job's
  own **status file and lock** (§7) say what happened to it:
  - the job is still running (lock held; only possible outside a container): it is **adopted**, not re-run;
  - the job died mid-run, or never started: the row is marked `interrupted` and a new attempt (`attempt+1`) for
    the same `due_at` is created and run. Command ran 1..2 times (possibly partially), always ending with one
    completed attempt.
- Crash after the process finished but before the result was saved: the job's status file has its exit code,
  so the result is **recorded, not re-run**.
- Remaining duplicate window: the job is killed after its side effects but before it writes its exit line
  (e.g. the container stops a second after the command finished). It is re-run; this is the inherent price of
  at-least-once; **commands should be idempotent.** Every job gets `JOB_RUN_KEY` (§4) to de-duplicate on.

**What we do NOT guarantee**
- Exactly-once. Not achievable for arbitrary shell commands (side effects are outside our transaction).
- Execution on time during downtime (see misfire policy, §6).
- Multi-instance safety (out of scope; single instance assumed, enforced with a lock file/DB lock, see §10).

**One exception** (decided): a run whose result could not be recorded while the service kept running is
closed at the schedule's next occurrence and not re-run (with its real result if its status file has one, else
as `interrupted`); see §10 "Stuck-run repair".

**Bound on duplicates.** `max_attempts` per occurrence = 3 (crash recoveries only). A command that keeps killing
the service ends as `interrupted` with no further attempt, so a poison job cannot crash-loop forever.
A normal failure (non-zero exit) is **not** retried; the next occurrence simply runs on schedule.

## 3. Stack and decisions

| Area | Decision |
|---|---|
| Language | Python 3.12, asyncio throughout |
| HTTP | FastAPI + uvicorn (Pydantic v2 validation, OpenAPI for free) |
| DB | SQLite via SQLAlchemy 2.0 async + aiosqlite; WAL, `synchronous=FULL`, file on a docker volume. Postgres is a URL change (no SQLite-only SQL in the repo layer) |
| Migrations | None for v1: `create_all` at startup. Noted as follow-up (Alembic) |
| Cron parsing | `croniter` (parser explicitly out of scope). 5-field cron, evaluated in the schedule's IANA timezone via `zoneinfo` |
| Process execution | `asyncio.create_subprocess_exec("/bin/sh", "-c", command)` in its own session (`start_new_session=True`) |
| Tests | pytest + pytest-asyncio + httpx; one real kill-and-restart test (§9) |
| Tooling | uv, ruff check, ruff format |
| New deps (justify) | fastapi, uvicorn, sqlalchemy[asyncio], aiosqlite, croniter, pytest-asyncio, httpx. No others |
| Packaging | Single package `src/jobscheduler/`, `tests/`, `Dockerfile`, `docker-compose.yml` |

## 4. Domain model

### Schedule
| Field | Notes |
|---|---|
| `id` | UUID string |
| `name` | unique, 1–200 chars; the identity used by import/export |
| `trigger` | exactly one of `cron` (5-field string) or `interval_seconds` (int ≥ 1) |
| `timezone` | IANA name, default `UTC`; validated against `zoneinfo` |
| `command` | string, executed by `/bin/sh -c`; non-empty |
| `env` | optional `{str: str}`; merged over the service's environment |
| `cwd` | optional absolute path; must exist at run time, otherwise the run fails (exit code `null`, status `failed`) |
| `timeout_seconds` | optional, default 3600; on expiry the process group is killed, status `timed_out` (counts as failure) |
| `state` | `active` \| `paused` |
| `next_due_at` | UTC, null while paused |
| `created_at`, `updated_at` | UTC |

### Run (one row per attempt)
| Field | Notes |
|---|---|
| `id` | autoincrement integer (monotonic; used for pagination cursor) |
| `schedule_id` | FK, ON DELETE CASCADE |
| `due_at` | UTC occurrence this run is for |
| `attempt` | 1..3 |
| `status` | `running` \| `succeeded` \| `failed` \| `timed_out` \| `interrupted` \| `skipped` \| `missed` |
| `success` | bool or null while running. True only for exit code 0 |
| `started_at`, `finished_at` | UTC; null for `skipped`/`missed` |
| `claimed_at` | UTC when the scheduler claimed this attempt (committed the row) |
| `start_delay_ms` | **Start-delay meter:** `due_at` → process actually spawned (taken when the process exists). Null if it never started. Breakdown: `claimed_at − due_at` = scheduler/loop lag; `started_at − claimed_at` = waiting for a concurrency slot. Metered only for runs claimed by the scheduler tick; **null for recovery re-runs** (their delay would be downtime, not scheduler latency) |
| `duration_ms` | integer |
| `exit_code` | int or null (null if killed by signal, spawn failure, timeout, interrupted) |
| `pid` | informational only (diagnostics); never used to signal processes |
| `stdout`, `stderr` | captured output, text (UTF-8, `errors=replace`), only the **tail** is kept, each capped at 8 KiB (8192 bytes, `OUTPUT_LIMIT_BYTES`, under the 10 KB limit); when earlier output was dropped, `*_truncated=true`. The child writes straight to per-run files `<OUTPUT_DIR>/<run_id>.stdout/.stderr` (no pipes, no in-memory buffering); only the last 8 KiB is ever read: at finish (stored in the DB, files deleted), on `GET` of a `running` run (live tail, not stored), and by recovery/repair for an interrupted run (stored, files deleted). `OUTPUT_DIR` defaults to `run-output/` next to the SQLite file, so it shares the data volume and survives a restart |
| `stdout_truncated`, `stderr_truncated` | bool |
| `reason` | short text for `skipped`/`missed`/`interrupted`/spawn errors, recovery and adoption notes |

Unique constraint: `(schedule_id, due_at, attempt)`. This is the DB-level guard that the same attempt cannot be
created twice.

## 5. API (JSON, base `/api/v1`)

| Method & path | Behaviour |
|---|---|
| `POST /schedules` | Create. 201 + schedule. 409 on duplicate name, 422 on invalid cron/tz/trigger |
| `GET /schedules` | List, paginated (`limit` ≤ 200 default 50, `cursor`), ordered by name |
| `GET /schedules/{id}` | Read, 404 if missing |
| `PATCH /schedules/{id}` | Update fields (recomputes `next_due_at` if trigger/timezone changed). *Optional; included only if time allows* |
| `POST /schedules/{id}/pause` | Idempotent. Sets `paused`, clears `next_due_at`. A run already in flight is **not** killed |
| `POST /schedules/{id}/resume` | Idempotent. Sets `active`, `next_due_at` = next occurrence **after now** (paused time is never back-filled) |
| `DELETE /schedules/{id}` | 204. Cascades history. In-flight process is killed |
| `GET /schedules/{id}/runs` | History, **newest first**, keyset pagination: `?limit=50&cursor=<opaque>`; response `{items, next_cursor}`. Optional `status` filter. Items include the tails (small enough) |
| `GET /schedules/{id}/runs/{run_id}` | One run including captured `stdout`/`stderr` tails and truncation flags |
| `GET /schedules/export` | `{"version":1,"schedules":[...]}` (no ids, no history, no runtime state except `state`) |
| `POST /schedules/import` | Body = export document. `?on_conflict=fail\|skip\|replace` (default `fail`). All-or-nothing in one transaction. Matches by `name`. Returns `{created, skipped, replaced}` |
| `GET /healthz` | 200 when DB reachable and scheduler loop alive |

Errors use one shape: `{"error": {"code": "...", "message": "..."}}`.
Route order note: `/schedules/export` and `/schedules/import` are declared before `/{id}`.

## 6. Scheduling semantics

- **Clock:** all stored times are UTC; cron evaluated in the schedule's timezone. DST: gaps and overlaps follow
  `croniter` behaviour, not custom-handled. Verified: a time inside the spring-forward gap (e.g. 02:30
  Europe/Berlin on 2026-03-29) runs at the first valid instant after the gap (03:00 local), not skipped.
  Fall-back overlap behaviour is unverified (see `docs/TODO.md`). A `Clock` object is injectable for tests.
- **Interval:** fixed-rate anchored on `created_at` (or the resume instant), i.e. `anchor + k·interval`; no drift.
- **Loop:** one asyncio task. Sleep until `min(next_due_at)` of active schedules, or until woken by an API change
  (`asyncio.Event`). No fixed polling beyond a 30 s safety re-check. Timer resolution about 1 s.
- **Claim (the core invariant), one transaction per schedule.** A tick scans the ids of due schedules, then
  claims each in its own transaction: re-read the schedule (skip if it was paused, deleted or claimed since the
  scan), close any stuck run, write `missed`/`skipped` rows and the `Run(status=running, attempt=1)` row,
  advance `schedule.next_due_at` with a **conditional update** (`WHERE state='active' AND next_due_at =
  <value read>`; if no row matches, the claim is rolled back and abandoned), **commit**, then spawn
  immediately (no `await` between commit and spawn).
  The loop is the sole claimant (single instance), plus the unique constraint as a backstop.
  Why per schedule (decided over one transaction per tick): a DB error claiming one schedule (e.g. at commit)
  rolls back only that schedule, which stays due and is retried next tick (logged at ERROR; the loop backs off
  1 s instead of spinning); the others are claimed and run. The first due job starts after its own commit, not
  after the whole batch, and the write lock is held briefly so run results and API writes interleave. Cost:
  one fsync per claimed schedule instead of per tick (fine for tens to hundreds of simultaneous dues; batching
  claims is the fallback if bursts grow). The guarantee is unchanged: it only needs each run's row committed
  before its own spawn.
- **Misfire policy: coalesce.** If more than one occurrence is overdue (downtime, slow loop), run **one**
  catch-up for the *latest* occurrence `<= now`, with `reason="late: N earlier occurrence(s) missed"`. The
  earlier overdue occurrences are recorded as `missed` rows, capped at the **earliest 100**; the 100th row's
  reason notes the remainder. Counting: interval schedules are exact (arithmetic). Cron schedules find the
  latest occurrence directly (`get_prev`) and walk forward at most 100 steps, so a long outage costs O(100),
  not O(outage); beyond the cap the count is reported as a lower bound (`late: >=101 ...`,
  `+more further missed, not recorded or counted`). `next_due_at` then advances to the first occurrence after
  now.
- **Overlap policy: skip and record.** If a run for the same schedule is still `running` when an occurrence is
  due (typically a long-running job), no process is started; a `skipped` row is written with
  `reason="previous run <id> still running"` (plus `; late: N earlier occurrence(s) missed` when the occurrence
  was also late) and `next_due_at` advances. At most one live process per schedule.
- **Bad schedule isolation.** Due times for each schedule are computed before any row is written for it. If
  that raises (e.g. a stored cron that no longer resolves after a tz-data change), the error is logged at ERROR
  with the schedule id and name, nothing is written for it, and it is **auto-paused** (`state=paused`,
  `next_due_at=null`, `paused_reason="auto-paused: cannot compute due times: ..."`, visible in the API); the other
  schedules in the tick proceed. Resume is refused (422) while it is still broken; fix it with import
  `on_conflict=replace` (or delete it). `paused_reason` is null for user pauses and cleared on resume/replace.
  Validation rejects crons that never fire (e.g. `0 0 31 2 *`) up front. Responses don't re-validate stored
  schedules, so such a row can still be read, listed, exported, paused or deleted.
- **Concurrency cap:** global `MAX_CONCURRENT_RUNS` (default 16) via semaphore. An occurrence waiting for a slot
  still has its run row created at claim time; `started_at` is set when the process actually starts. (Row status
  `running` covers both; `started_at` null means waiting. Keeps the claim atomic.)
- **Outcome:** exit code 0 → `succeeded`, `success=true`. Non-zero → `failed`. Timeout → `timed_out`. Spawn error
  (bad cwd, missing shell) → `failed`, `exit_code=null`, `reason` set.
- **Pause during a claim race:** pause/resume/delete take the same per-process asyncio lock as each claim, so a
  claimed occurrence either happened before the pause or doesn't happen. A pause between the scan and a claim is
  honoured (the claim re-reads the schedule).

## 7. Crash recovery (startup sequence)

**The job's status file.** Every attempt gets `<OUTPUT_DIR>/<schedule_id>-<YYYYmmddTHHMMSSZ>-<attempt>.status`
(due time in UTC). The `/bin/sh` we spawn anyway (no extra process or interpreter) appends
`start <local time with UTC offset> <pgid>` before running the command and `exit <code>` after it; the command
runs in a subshell, so its own `exit` cannot skip the exit line. Before spawning, the service takes an exclusive
`flock` on the file and hands the descriptor to the job; the service then closes its copy. The lock is therefore
held exactly as long as **any** process of the job (the shell, the command, anything it started in the
background) is alive, and the kernel releases it however they die. Reading the file and trying the lock never
needs a pid.

**Job environment.** `JOB_RUN_KEY=<schedule_id>:<due_at as YYYY-mm-ddTHH:MM:SSZ>` (one per occurrence, the same
for every attempt, so a job can de-duplicate a re-run) and `JOB_ATTEMPT=<n>`. They override a schedule's own
`env` entries of the same name.

**Startup sequence**
1. Open DB, `create_all`.
2. Acquire single-instance lock (§10).
3. Find all runs with `status='running'`: left by the previous instance (only one instance exists). For each:

   | status file | lock | outcome |
   |---|---|---|
   | has an `exit` line | any | record that result (`succeeded`/`failed`, exit code, times from the file); not re-run |
   | no `exit` line | **held** | **adopt**: row stays `running` (reason `adopted after restart: job still running`) |
   | `start` line only | free | died mid-run: `interrupted` (`service stopped while running`), re-run |
   | missing / no `start` | free | never started: `interrupted` (`service stopped before the command started`), re-run |

   A re-run inserts attempt+1 for the same `due_at` as `running` in the same transaction, then spawns it
   (claim-before-spawn). Below `MAX_ATTEMPTS`=3 only; at the limit the row stays `interrupted` and an error is
   logged. The re-run happens even if the schedule was paused since: the claim already committed to it.
4. Delete every output/status file except those of adopted runs (closed runs' tails are in the DB).
5. **Adopted runs** are tracked like in-flight runs (the schedule counts as busy, so an overlapping occurrence is
   `skipped`; deleting the schedule stops it). A watcher re-tries the lock every second. When it is released,
   the file decides as above: an exit line is recorded, no exit line means the job died, so `interrupted` and
   re-run. The job's timeout still applies, counted from the `start` line: at the deadline the run is closed as
   `timed_out`, and the job's process group (the pgid from the `start` line, also the run's `pid`) is killed
   **only if proven to be the job's**: the lock is still held and, on Linux, `/proc` shows a process of that
   group holding the status file open. A held lock means the group still has members, and a process group id is
   not reused while it has members, so the kill cannot hit an unrelated process. Where `/proc` is missing
   (macOS), the run is closed as `timed_out` without killing anything (reason says so).
6. For schedules whose `next_due_at` has passed, normal misfire policy applies.
7. Start the HTTP server and scheduler loop.

Schedules are plain rows, so they cannot be "lost" by a restart. Durability relies on SQLite `synchronous=FULL` +
WAL and a docker volume.

**Deployment matters.** In a container (`docker compose`, with `init: true`), the service's death stops the
container and kills every job, so after a restart nothing is ever adopted: jobs that hadn't written an exit line
are re-run. On a host, jobs outlive the service and are adopted. Both are tested end to end (§9).

**Known residual risks (accepted, documented):**
- A job that leaves a background process holding the lock (e.g. `cmd &` that inherits the descriptor) keeps an
  adopted run `running` until that process exits or the timeout. (In normal execution the same job is recorded
  when its shell exits; the leftover process is not waited for.)
- The pgid-reuse gap: a process that left the job's process group (`setsid`) but kept the lock can keep the
  lock held after the group itself is empty and its id reused. The `/proc` check closes this on Linux.
- Status files are written by the job's shell on the data volume; a job that deletes or rewrites its own
  status file (it is told nothing about it) can confuse recovery.

## 8. Import/export

- Export is deterministic (sorted by name) and round-trips: `import(export())` into an empty DB reproduces
  all schedules and their `state`.
- Import validates every entry with the same validators as `POST /schedules` before writing anything.
- `version` must equal 1, otherwise 422.
- Imported active schedules get `next_due_at` computed from import time (no back-fill).
- History is never exported or imported.

## 9. Test strategy

**Mandatory — kill-mid-run test** (`tests/test_crash_recovery.py`, real processes, no mocks of the guarantee):
1. Start the service as a subprocess (`python -m jobscheduler`) with a temp SQLite file and a short interval
   schedule created over HTTP. Command appends `start <pid>` to a marker file, sleeps ~3 s, appends `end`.
2. Wait until the marker file shows `start`, pause the schedule (so only this occurrence is in play; pause
   does not touch the in-flight run), then `SIGKILL` the service process. The status file shows `start` only.
3. Two variants:
   - **container**: also `SIGKILL` the job's process group (what a container stop does), restart. Assert the
     first attempt is `interrupted` with the output it produced before the kill, attempt 2 for the **same
     `due_at`** reaches `succeeded` with its output captured, the marker shows exactly two starts matching the
     recorded pids, with `JOB_ATTEMPT` 1 and 2 and the same `JOB_RUN_KEY`;
   - **host**: leave the job running, restart. Assert the run is adopted and recorded `succeeded` as attempt 1
     with its full output (including what it printed after the restart), and the marker shows one start.
4. Both: no `(due_at, attempt)` duplicates; every start in the marker maps to a run row; no other occurrence
   executed; output and status files are removed.

**Graceful shutdown end to end** (same file, real processes, `SHUTDOWN_GRACE_SECONDS=1`): SIGTERM with a
job shorter than the grace -> the stopping instance records it (no recovery note); with a job longer than
the grace -> the service exits after about the grace, the job keeps its lock, and the next start adopts it
and records it as attempt 1 (one execution).

`tests/test_adoption.py` covers each row of the §7 table in-process (restart = leave one app lifespan and enter
another; graceful shutdown leaves jobs running), the adopted timeout (killed on Linux, not on macOS) and delete
of an adopted run.

**Supporting tests (fast, in-process with a fake clock), added as time allows, in this priority:**
1. Claim is atomic: due occurrence produces exactly one run row; concurrent ticks don't duplicate.
2. Misfire coalescing and overlap skipping produce the specified rows.
3. Pause/resume semantics (no back-fill).
4. Pagination newest-first with cursor stability while new runs are inserted.
5. Export → import round trip; `on_conflict` modes; atomic failure on one bad entry.
6. Validation: bad cron, bad tz, both/neither trigger.

## 10. Operations

- `docker compose up` builds the image and starts one service on port 8000 with a named volume at `/data`
  (`DATABASE_URL=sqlite+aiosqlite:////data/scheduler.db`).
- Single-instance enforcement: exclusive `flock` on `/data/scheduler.db.lock`; second instance exits with an error.
- Config via env: `DATABASE_URL`, `MAX_CONCURRENT_RUNS` (16), `DEFAULT_TIMEOUT_SECONDS` (3600),
  `OUTPUT_LIMIT_BYTES` (8192), `OUTPUT_DIR` (`run-output/` next to the DB), `SHUTDOWN_GRACE_SECONDS` (30),
  `START_DELAY_WARN_SECONDS` (5: a start later than this after `due_at` is logged at WARNING, else INFO),
  `LOG_LEVEL`.
- Graceful shutdown (SIGTERM): stop claiming, let in-flight runs finish and record for up to
  `SHUTDOWN_GRACE_SECONDS` (30); jobs still running then are **left running** (not killed), and their rows
  stay `running`, so the next start handles them exactly like after a crash (one code path for the guarantee):
  adopted on a host, re-run in a container (where the container stop kills them).
- **Stuck-run repair.** If recording a run's result fails (e.g. DB error) while the service stays up, the row
  stays `running` and the failure is logged at ERROR (`run=<id> failed to execute/record ...`). The output files
  are kept. A `running` row with no in-flight task in this process can only be such a row (single instance;
  recovery runs before the loop), so when that schedule's **next occurrence is due**, the tick closes it in the
  claim transaction. If the job's status file has an exit line, its result is recorded (reason `result was not
  recorded; closed at next occurrence; result taken from the job's status file`); otherwise the row becomes
  `interrupted` (reason `result was not recorded; closed at next occurrence, not re-run`). The output tail is
  kept from its files either way, and the **current occurrence runs normally**. Logged at WARNING
  (`closing stuck run=<id> ...`).
  **Decision / exception to §2:** the stuck occurrence is *not* re-run; the current occurrence supersedes it.
  Rationale: its process was started (it ran, or was killed because its start could not be recorded), and
  running the same command now is preferred over delaying the current occurrence behind a retry. If the service
  restarts before the next occurrence, startup recovery handles the row instead and *does* re-run it.
  Limitation: a paused schedule, or one with a long period, stays stuck until its next due time or a restart.
- **`GET /metrics`** (Prometheus text format, hand-written, no client dependency). Gauges at scrape time:
  `jobscheduler_scheduler_up`, `jobscheduler_runs_in_flight`, `jobscheduler_schedules{state}`. Counters, per
  process (reset on restart): `jobscheduler_runs_total{status}` (rows closed by this process: succeeded, failed,
  timed_out, missed, skipped, interrupted), `jobscheduler_claim_failures_total`,
  `jobscheduler_record_failures_total`, `jobscheduler_stuck_runs_closed_total`,
  `jobscheduler_recovered_runs_total`, `jobscheduler_adopted_runs_total`,
  `jobscheduler_schedules_auto_paused_total`. Histogram:
  `jobscheduler_start_delay_seconds` (tick-claimed runs only; buckets 0.1 s to 300 s).
- Logging: structured single-line logs for claim, start, finish, recovery.
- Container runs as non-root; image contains `sh` and common tools only. Binaries a job needs must be installed in
  the image (documented).

## 11. Security assumptions

- The API executes arbitrary commands by design. **Auth is out of scope for v1**: the API is unauthenticated and
  compose binds to `127.0.0.1:8000` only. Anyone who can reach the API can run code in the container.
- `env` values may contain secrets. **Decision:** stored in plaintext and returned in full on read and export
  (export must be usable for moving between environments). Flagged in README. Captured stdout/stderr may also
  contain secrets and is readable through the API.

## 12. Explicit assumptions

1. One instance, one host, local disk; no clustering.
2. Wall-clock is sane (NTP). A forward jump is handled like downtime (coalesced); a backward jump delays the
   next occurrence but cannot cause a duplicate claim.
3. Commands are idempotent or tolerate being re-run after a crash (they get `JOB_RUN_KEY`/`JOB_ATTEMPT`).
9. Linux or macOS with `flock` (the container is Linux). On a host without `/proc`, an adopted job past its
   timeout is closed but not killed.
4. Cron is standard 5-field (no seconds, no `@reboot`); `@hourly`-style aliases accepted if `croniter` supports them.
5. `due_at` has second precision.
6. Run history retention is not built (we didn't get to it): rows accumulate indefinitely. Output is capped
   at 2×8 KiB per run, so growth is dominated by row count.
7. Schedule names are unique and are the cross-environment identity.
8. No retry on ordinary failure; no backoff; no dependencies between jobs.

## 13. Out of scope

UI, multi-instance/leader election, writing a cron parser, hosting beyond local compose, authN/Z (decided out of scope), metrics beyond the basic `/metrics` endpoint, job output streaming, Alembic migrations, per-user tenancy.

## 14. Build plan (target ≈ 3.5 h)

| # | Step | Est. |
|---|---|---|
| 1 | Scaffold (uv, pyproject, ruff, pytest), config, DB engine + models, Clock | 25 min |
| 2 | Schedule service: validation, next-due computation (cron/interval/tz), CRUD + pause/resume | 35 min |
| 3 | FastAPI routes, error shape, pagination, export/import | 35 min |
| 4 | Executor (subprocess, timeout, output capture with cap, process-group kill of own children) | 25 min |
| 5 | Scheduler loop: claim transaction, misfire, overlap, concurrency cap | 35 min |
| 6 | Startup recovery + instance lock + graceful shutdown | 20 min |
| 7 | **Kill-mid-run test** | 30 min |
| 8 | Dockerfile, compose, README (guarantee, assumptions, idempotency note) | 15 min |
| 9 | Supporting tests in priority order, ruff, buffer | remaining |

Cut line if behind schedule: drop `PATCH` and the `missed` row capping detail. Never cut: claim-before-spawn, recovery, the kill test.
