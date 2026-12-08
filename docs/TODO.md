# TODO

## Missing tests (fill in)

Steps 1–3 are covered only by the happy paths in `tests/test_api.py` and `tests/test_triggers.py`. Still to write:

- [ ] **DST edges** for cron schedules (spring-forward gap, fall-back overlap) in a non-UTC timezone.
- [ ] **`@alias` crons** (`@hourly`, `@daily`): confirm accepted/rejected as the spec says.
- [ ] **Delete cascade**: deleting a schedule removes its runs (FK `ON DELETE CASCADE` with `PRAGMA foreign_keys=ON`).
- [ ] **Cursor validation**: malformed/garbage cursors return 422 for schedules and runs.
- [ ] **Limit bounds**: `limit=0` / `limit=201` return 422.
- [ ] **PATCH** (if implemented).
- [ ] **Pause/resume vs. in-flight run** once the executor exists (pause does not kill; delete does).
- [ ] **Import `replace`** resets `next_due_at`/anchor; imported paused schedules stay paused with no `next_due_at`.
- [ ] **Unknown fields** rejected (`extra="forbid"`) on create and import.
- [ ] Steps 4–9 from `SPEC.md` §9: executor, claim atomicity, misfire/overlap, **kill-mid-run test (mandatory)**.
