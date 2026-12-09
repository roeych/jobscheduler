# JobScheduler: design notes

Written for whoever picks this up next. It explains what the service promises, why the code is shaped
the way it is, what was tried and dropped, and what was assumed because nobody said otherwise.
`docs/SPEC.md` is the detailed spec (field by field, endpoint by endpoint); this document is the
reasoning. `README.md` covers running it and what is unfinished.

## 1. The shape of it

One Python process (FastAPI + asyncio) with a SQLite database on a docker volume.

| Module | Role |
|---|---|
| `api.py` | HTTP routes, `/healthz`, `/metrics`, app lifespan (lock, recovery, loop start/stop) |
| `service.py` | Schedule CRUD, pause/resume, run history, import/export. Holds `state_lock` and the `wake` event |
| `scheduler.py` | The loop, **claims**, startup recovery, stuck-run repair, run execution and recording |
| `executor.py` | Runs one command: `/bin/sh -c` in its own process group, timeout, output to files |
| `output.py` | Per-run output files and tail reading |
| `triggers.py` | Next-due computation (cron via `croniter`, fixed-rate intervals) and validation |
| `models.py` / `schemas.py` | Tables (`schedules`, `runs`) and API shapes |
| `instance_lock.py` | `flock` that makes a second instance on the same DB refuse to start |
| `metrics.py` | In-process counters + start-delay histogram, Prometheus text format |

Every attempt to run something is a row in `runs`. A row is created `running` and ends in exactly one of
`succeeded`, `failed`, `timed_out`, `interrupted`; rows that never started are `missed` or `skipped`.

## 2. The guarantee: at-least-once

**Statement.** Every occurrence the scheduler *claims* is executed to completion at least once, unless
it is interrupted three times. A command may run more than once; it never runs without a run row
recording it, and it never runs twice silently: each extra execution is its own attempt row
(`attempt` 1..3, same `due_at`).

**Mechanism: claim before spawn.** For each due schedule, one transaction:

1. writes the `running` row (plus any `missed`/`skipped` rows for that schedule),
2. advances `schedules.next_due_at`,
3. commits.

Only after the commit is the process spawned, with no `await` in between. Then, by where a crash lands:

| Crash happens | State after restart | What recovery does | Executions of that occurrence |
|---|---|---|---|
| before the commit | no row, `next_due_at` not advanced | nothing; the occurrence is still due and is claimed normally | 1 |
| after commit, before or during the process | row `running` | marks it `interrupted`, claims attempt 2 for the same `due_at`, runs it | 1 or 2 (the first may be partial) |
| after the process exits, before its result is saved | row `running` | same as above | 2 |

At startup every `running` row is, by construction, abandoned: the instance lock means only one process
can use the database, and recovery runs before the loop starts. So recovery needs no heartbeat and no
guessing.

**Why at-least-once and not at-most-once.** The brief says "we care that it ran". At-most-once would
mean a crash mid-run silently loses that night's test suite. At-least-once costs a possible duplicate,
which is visible in the history and is survivable if commands are idempotent. Exactly-once is not on
offer for arbitrary shell commands: their side effects are outside our transaction.

**What is explicitly not guaranteed (and is written in the spec):**

- **Occurrences during downtime are not each run.** They are coalesced: one late run for the newest
  overdue occurrence, the rest recorded as `missed` (see §3.3). The guarantee covers claimed occurrences.
- **A run whose result can't be saved while the service stays up is not re-run.** It is closed as
  `interrupted` when that schedule's next occurrence comes due, and that occurrence runs instead (§3.5).
  This is the one place the guarantee is deliberately weakened.
- **Overlap after a hard kill outside a container.** Recovery never signals old processes (§3.4), so the
  attempt-1 child can still be running while attempt 2 starts.
- **Ordinary failures are not retried.** A non-zero exit is a recorded failure, not an interruption.

**How it is proven.** `tests/test_crash_recovery.py` starts the real service (`python -m jobscheduler`)
on a temp database, waits until a job has visibly started (it writes to a marker file), `SIGKILL`s the
service, restarts it on the same database, and checks the job's own side effects against the history:
attempt 1 `interrupted`, attempt 2 for the same `due_at` `succeeded` with its output captured, exactly
two `start` lines in the marker, both matching recorded run pids, and no other occurrence executed. It
passed in repeated runs, and the same scenario was run by hand against the Docker image (`docker kill -s
KILL` then `docker start`).

What the kill test does **not** cover: it pauses the schedule just before the kill so the history is
about one occurrence (pausing does not touch the in-flight run, and recovery still re-runs a claimed
occurrence of a paused schedule). The crash window *between commit and spawn* is covered by the same
recovery code but has no dedicated test.

## 3. Decisions and why

### 3.1 SQLite (via SQLAlchemy async + aiosqlite)
Single instance was given, so a separate database server buys nothing but setup. WAL mode with
`synchronous=FULL` makes a commit durable before we spawn, which is what the guarantee rests on. The
repository layer uses no SQLite-only SQL, so Postgres is mostly a `DATABASE_URL` change. Cost: no
migrations (`create_all` at startup); schema changes during development meant deleting the local DB.

### 3.2 One claim transaction per schedule
`tick()` scans the ids of due schedules, then `_claim()` handles each in its own transaction: re-read
the schedule under `state_lock` (skip it if it was paused, deleted or already claimed since the scan),
close any stuck run, write rows, advance `next_due_at`, commit, spawn. A DB error claiming one schedule
rolls back only that schedule; it stays due, an ERROR is logged, and the loop backs off 1 s instead of
spinning. See §4.1 for the design this replaced.

**The claim is conditional in the database.** SQLite has no row locks, and `state_lock` only covers
writers inside this process. So the claim advances the schedule with
`UPDATE schedules SET next_due_at = :new WHERE id = :id AND state = 'active' AND next_due_at = :seen`
and abandons the claim (rollback, WARNING) if no row matched. A schedule paused, deleted or claimed by
any other writer between the read and the write therefore cannot produce a run, with or without the
lock. This also keeps the claim correct if the database moves to Postgres. A run that was already
claimed before a pause keeps going (pause doesn't stop in-flight runs); before a delete, it is killed.

### 3.3 Missed occurrences: coalesce, with a cap
After downtime, running every missed occurrence would make a licence check that runs every 5 minutes
fire hundreds of times at once. So one catch-up run for the newest occurrence at or before now, flagged
`late: N earlier occurrence(s) missed`, and `missed` rows for the earlier ones. Rows are capped at the
earliest 100 per catch-up. Interval schedules count exactly (arithmetic). Cron schedules find the
newest occurrence directly (`get_prev`) and walk forward at most 100 steps, so a month of downtime on an
every-minute cron costs about 100 steps, not about 43,000; beyond the cap the count is a lower bound
(`>=101`).

### 3.4 Recovery never kills old processes
An earlier draft killed leftover children by pid on restart. Dropped: in a container the children die
with the container anyway, and on a host a pid can be reused by an unrelated process. The accepted cost
is the overlap described in §2. The service does kill its *own* children while it still holds their
handles: on timeout, on schedule delete, and after the shutdown grace period.

### 3.5 Stuck runs: close and continue
If saving a run's result fails while the service keeps running, the row stays `running` (logged at
ERROR). A `running` row with no task in this process can only be that, so the schedule's next claim
closes it as `interrupted` (with whatever output its files hold), logs a WARNING, and runs the current
occurrence normally. We considered re-running the stuck occurrence and skipping the current one, which
keeps at-least-once intact, and chose not to: the stuck process was started, and running the same
command now beats queuing the current occurrence behind a retry. If the service restarts first,
startup recovery does re-run it.

### 3.6 Overlap: skip and record
At most one live process per schedule. An occurrence that comes due while the previous run is still
going (usually a long job) is recorded `skipped` with `previous run <id> still running` (and the late
note, if it was also late). Queuing was rejected because it builds a backlog on slow jobs.

### 3.7 A schedule whose due time can't be computed is auto-paused
For example a stored cron that stops resolving after a timezone-data change. Due times are computed
before anything is written for that schedule. If that fails, the schedule is paused with
`paused_reason="auto-paused: ..."` (visible in the API), an ERROR is logged, and the other schedules
proceed. Resume returns 422 until it is fixed (import with `on_conflict=replace`, or delete).
Validation also rejects crons that never fire (`0 0 31 2 *`). A first version retried such a schedule
every 60 s instead; it was dropped because the problem was only visible in the logs.

### 3.8 Output: files, tail only
The child writes straight to `<OUTPUT_DIR>/<run_id>.stdout|.stderr`. Only the last 8 KiB per stream is
ever read: when the run finishes (stored, files deleted), on `GET` of a running run (live tail), and by
recovery or stuck-run repair (so an interrupted attempt keeps its pre-crash output). `OUTPUT_DIR`
defaults to a folder next to the database, on the same volume, so it survives restarts. See §4.2 for
the design this replaced.

### 3.9 Start delay is metered for tick claims only
`start_delay_ms` = `due_at` → process actually spawned, plus `claimed_at` to split it into scheduler
lag (`claimed_at − due_at`) and waiting for a concurrency slot (`started_at − claimed_at`). Recovery
re-runs are not metered: their delay would be downtime, which would swamp the signal.

### 3.10 Metrics are hand-written and per process
`/metrics` is Prometheus text without a client library (no new dependency). Counters live in the process
and reset on restart, as Prometheus counters are allowed to. They are not derived from the database,
because deleting a schedule cascades its runs and would make counters go down.

### 3.11 Smaller ones
- **Single-instance lock:** `flock` on `<db>.lock`; a second instance fails to start.
- **Interval schedules are fixed-rate**, anchored at creation or resume (`anchor + k·interval`), so they
  don't drift. Resume never back-fills the paused time.
- **Timeouts** kill the whole process group (the command runs in its own session) and count as failure.
- **Graceful shutdown (SIGTERM):** stop claiming, give in-flight runs 30 s, then kill them and leave
  their rows `running`, so the next start treats them exactly like a crash: one code path.

## 4. Two designs we dropped

### 4.1 One transaction for the whole tick
The first scheduler claimed every due schedule in a single transaction, then spawned them all. It
satisfied the guarantee just as well (the guarantee only needs each row committed before its own
spawn). It was dropped after reviewing what happens on failure:

- any error at commit (a constraint violation, a full disk) rolled back the entire tick; the loop retried
  and hit the same error, so **one bad schedule stalled every schedule**;
- with many jobs due together (say 500 at midnight), none started until all 500 were claimed;
- the SQLite write lock was held for the whole batch, delaying run results and API writes.

Per-schedule claims fix all three. Their cost is one disk sync per claimed schedule instead of one per
tick; at the expected scale (tens to hundreds of simultaneous dues) that is negligible. If bursts grow,
claims could be committed in small batches with per-schedule fallback.

### 4.2 Capturing output through pipes into memory
The first executor read stdout and stderr through pipes into rolling 8 KiB in-memory buffers, and
flushed the tails to the database when the run finished. Dropped because:

- an interrupted run lost all of its output: it only existed in the memory of the process that died;
- a background grandchild holding the pipe open kept the reader alive after the command exited, which
  needed a "drain grace" timeout and an "output may be incomplete" note;
- there was no way to look at the output of a run still in progress.

Writing to files removed all three: recovery can read an interrupted attempt's tail, there is no pipe to
drain, and `GET` on a running run reads the live tail. The cost is that a very chatty job's file grows
on disk while it runs (§6).

### Also considered and not taken
- **At-most-once** (mark in-flight runs `interrupted`, never re-run): contradicts "we care that it ran".
- **Killing orphaned children by pid on restart** (§3.4).
- **Re-running a stuck occurrence at the next due time** (§3.5).
- **Retrying a broken schedule every 60 s** instead of pausing it (§3.7).
- **Keeping the first 256 KiB of output** (the head): the end of the output is where failures are.

## 5. Things assumed because nobody said

| Assumption | Where it shows |
|---|---|
| Commands are idempotent, or tolerate running twice after a crash | the guarantee itself |
| Commands run via `/bin/sh -c`; binaries they need are installed in the image | `executor.py`, `Dockerfile` |
| A failed run is not retried; the next occurrence runs on schedule | not built (see README) |
| One instance, local disk; no clustering | instance lock |
| The wall clock is sane (NTP). A forward jump is treated like downtime (coalesced). A backward jump delays the next occurrence but cannot cause a duplicate claim: every claim is after the stored `next_due_at`, and `(schedule_id, due_at, attempt)` is unique | `scheduler.py` |
| Cron is 5-field (plus `@hourly`-style aliases that `croniter` accepts); second precision is enough | validation |
| Default timezone is UTC; DST behaviour is `croniter`'s (a time in the spring-forward gap runs at the first valid time after it; fall-back is unverified) | `triggers.py` |
| Interval schedules first fire one interval after creation, then fixed-rate | `triggers.py` |
| Schedule `name` is unique and is the identity across environments (import matches on it) | import/export |
| Import is all-or-nothing; history is never exported | `service.py` |
| Resuming does not back-fill the paused time | `service.py` |
| A pause does not stop a run already in flight; a delete does (and deletes its history) | `service.py`, `api.py` |
| Default timeout 1 h; at most 16 concurrent runs; 8 KiB output tail per stream | `config.py` |
| No authentication; the API runs arbitrary commands, so compose binds it to localhost | `docker-compose.yml` |
| `env` values and output may contain secrets and are stored and returned in plain text | API, export |
| At most 3 attempts per occurrence after interruptions; a command that keeps killing the service gives up | `MAX_ATTEMPTS` |

## 6. Known weak spots

- A job's output file grows without limit while it runs; a runaway job can fill the data volume.
- No history retention: we didn't get to it, so run rows accumulate indefinitely.
- A stuck run on a paused schedule, or one with a long period, stays `running` until its next due time or
  a restart.
- A claim that keeps failing at commit logs an ERROR about once a second, uncapped.
- No migrations: any schema change needs Alembic before this has real data.
- `/metrics` queries the database on every scrape; if the database is down, the scrape returns 500.

## 7. Bugs found and fixed

None of these came from a chaos mode (it was not built, see README); they came from tests written
against the hard paths and from reviewing the code line by line.

| Bug | Found by | Fix |
|---|---|---|
| The final result update overwrote the claim's `late: N missed` note with the executor's (empty) reason | misfire test | both notes are kept |
| A cron that is valid syntax but never fires (`0 0 31 2 *`) gave a 500 on create, and if stored would have failed every tick | reviewing `tick()` | validation computes one next time and rejects it with 422; due-time errors are isolated per schedule |
| API responses re-validated stored schedules, so one stored schedule that no longer validated broke `GET /schedules` and export for everyone | bad-schedule test | responses use an unvalidated field model; only create/import validate |
| One commit error in the batched claim stalled all schedules | reviewing the claim design | per-schedule claims (§4.1) |
| The cron catch-up walked every missed occurrence under the lock (about 43,000 steps after a month of downtime) | explaining the missed-row cap | `get_prev` + at most 100 steps |
| `now` was read before waiting for `state_lock`, so a claim behind a slow import used a stale time | reviewing `tick()` | read it after the lock is held |
| The kill test asserted the interrupted attempt's exact output, which races with the still-running orphan child | reviewing the test | assert the deterministic prefix only |
| The spec claimed a DST-gap time is skipped; `croniter` actually runs it after the gap | probing `croniter` | spec corrected |

## 8. How the decisions were reached

This was built with an AI assistant (Claude). Several of its first proposals were overruled; the
history of `docs/SPEC.md` and the commits shows the result. The main ones:

| The assistant proposed | Changed to | Why |
|---|---|---|
| Kill leftover children by pid on restart | never signal on restart | pid reuse risk; containers make it moot |
| Store up to 256 KiB of output (the head) | tail only, under 10 KB | the end of the output is what matters |
| Rolling in-memory buffers | per-run files, tailed when needed | interrupted runs keep output; live tail |
| Re-run a stuck occurrence at the next due time, skipping the current one | close it as interrupted, run the current one | don't delay current work behind a retry |
| Retry an uncomputable schedule every 60 s | auto-pause it with a visible reason | silent in the API otherwise |
| One transaction per tick | one per schedule | failure isolation (§4.1) |
| Meter start delay for every run, including recovery | tick claims only | downtime would swamp the metric |

Reviews were also requested explicitly (for example "walk me through `Scheduler.tick`"), which is where
several of the bugs in §7 came from.

## 9. Where to start changing things

- **New run outcome or policy:** `Scheduler._claim()` is the only place rows are created for an
  occurrence; `Scheduler._execute()` is the only place results are recorded; `_interrupt()` is shared by
  recovery and stuck-run repair. Keep the rule: commit the row, then spawn.
- **Retries:** see README "What I did not finish"; it fits as a new row state claimed by `_claim()`.
- **Postgres:** change `DATABASE_URL`, drop the SQLite pragmas in `db.py`, replace `flock` with an
  advisory lock, add Alembic.
- **Tests:** `tests/conftest.py` gives a fake clock and an app with the loop off; call
  `app.state.scheduler.tick()` / `recover()` / `wait_idle()` directly. Real-process tests live in
  `tests/test_crash_recovery.py`.
