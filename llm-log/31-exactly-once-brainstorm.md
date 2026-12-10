# 31. What would exactly-once take?

- **Commit:** none (brainstorm only)
- **Outcome:** Short list of options (idempotency keys passed to the job, the job writing its own completion marker, transactional outbox) and why none gives exactly-once for arbitrary shell commands.

## Prompt (verbatim)

~~~text
what would it take to make it "exactly once" - brainstorm, but stay concise
~~~
