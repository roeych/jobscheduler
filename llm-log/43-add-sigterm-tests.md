# 43. Add both tests and commit

- **Commit:** `84fab3e` (committed as `b64f392`, squashed in entry 45)
- **Outcome:** Two end-to-end SIGTERM tests: a job within the grace period is recorded by the stopping instance; one past it is left running and adopted. Checked that the second test fails if shutdown kills jobs.

## Prompt (verbatim)

~~~text
yes, add both tests and commit
~~~
