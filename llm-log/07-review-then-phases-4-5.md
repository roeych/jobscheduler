# 07. Review, then executor and scheduler (steps 4–5)

- **Commit:** `adafb8e` (committed after prompt 10)
- **Outcome:** Review found the spec's DST claim was wrong (a time in the spring-forward gap runs after the gap, not skipped). Executor and scheduler loop built; a test caught a real bug (the final result overwrote the `late` note).

## Prompt (verbatim)

~~~text
Review previous work and if satisfied complete phases 4-5
~~~
