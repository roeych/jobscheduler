# TODO

## Missing tests (fill in)

Steps 1–3 are covered only by the happy paths in `tests/test_api.py` and `tests/test_triggers.py`. Still to write:

- [ ] **DST edges** for cron schedules: pin the spring-forward behaviour (gap time runs at 03:00 local) and
      verify fall-back overlap (runs once or twice?) in a non-UTC timezone.
- [ ] **`@alias` crons**: `@hourly` accepted, `@reboot` rejected (checked by hand, not in a test).
- [ ] **Delete cascade**: deleting a schedule removes its runs (FK `ON DELETE CASCADE` with `PRAGMA foreign_keys=ON`).
- [ ] **Cursor validation**: malformed/garbage cursors return 422 for schedules and runs.
- [ ] **Limit bounds**: `limit=0` / `limit=201` return 422.
- [ ] **PATCH** (if implemented).
- [ ] **Pause vs. in-flight run**: pause does not kill the running process (delete-kills is tested).
- [ ] **Import `replace`** resets `next_due_at`/anchor; imported paused schedules stay paused with no `next_due_at`.
- [ ] **Unknown fields** rejected (`extra="forbid"`) on create and import.
- [ ] **Concurrency cap**: with `MAX_CONCURRENT_RUNS=1`, a waiting run has `started_at=null` until a slot frees.
- [ ] **Graceful shutdown**: in-flight run past the grace is killed and its row left `running`.
- [ ] **Output disk usage**: output files grow unbounded while a job runs (only the tail is kept after).
      A runaway job can fill the data volume. Options: `RLIMIT_FSIZE`, or a size watchdog.
- [ ] **Stuck run on a paused schedule**: stays `running` until resume + next due, or a restart.
- [ ] **Crash between claim commit and spawn** (row `running`, no process ever started): covered by the
      same recovery path as the kill test, but not exercised by a dedicated test.
- [x] **SIGTERM end to end**: `tests/test_crash_recovery.py::test_sigterm_*`. A job within the grace is
      recorded by the stopping instance; one past it is left running, outlives the interpreter and is
      adopted. Still manual only: the Docker variant (`docker compose stop` -> the job dies with the
      container -> re-run on next start).
