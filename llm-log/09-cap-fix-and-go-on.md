# 09. Fix the cron catch-up cost, continue (steps 6–8)

- **Commit:** `adafb8e`
- **Outcome:** Cron catch-up bounded to about 100 steps; recovery, instance lock, the SIGKILL kill test, Docker and README. **Partial failure:** one of Claude's scripted edits deleted the misfire paragraph from the spec; Claude caught it in the diff and restored it.

## Prompt (verbatim)

~~~text
2. yea add that
go on
~~~
