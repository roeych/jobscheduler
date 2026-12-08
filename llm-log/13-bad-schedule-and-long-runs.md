# 13. One bad schedule must not fail the tick; busy = long run

- **Commit:** `4a9fd5e`
- **Outcome:** Per-schedule isolation of due-time errors (Claude's first version retried every 60 s, changed in the next prompt). `skipped` rows now name the still-running run. The new test exposed another bug: API responses re-validated stored schedules, so one bad row broke `GET /schedules` for everyone.

## Prompt (verbatim)

~~~text
 One bad schedule fails the whole tick - log error it
A busy occurrenc can be one that run long..
~~~
