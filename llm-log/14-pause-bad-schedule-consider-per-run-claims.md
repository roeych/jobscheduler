# 14. Pause a bad schedule; consider per-run claims

- **Commit:** `4a9fd5e` (auto-pause); the analysis led to `0720b6c`
- **Outcome:** **Pushback.** Claude's 60 s retry was only visible in logs; changed to auto-pause with `paused_reason`. Claude compared one transaction per tick with one per schedule and recommended per schedule (one bad commit stalled everything).

## Prompt (verbatim)

~~~text
Silent in the API - pause it

Consider for a moment - what claims would look like if we'd commit and spawn for each run individually?
~~~
