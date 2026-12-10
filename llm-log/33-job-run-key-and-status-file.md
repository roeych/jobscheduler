# 33. JOB_RUN_KEY and a status-file wrapper: what do you make of it?

- **Commit:** led to `84fab3e`
- **Outcome:** Claude agreed with the status file and suggested a run key without the attempt (stable across attempts, so a job can de-duplicate a re-run), plus a separate `JOB_ATTEMPT`; it raised that a still-running orphan after a restart would need to be "adopted".

## Prompt (verbatim)

~~~text
Lets add JOB_RUN_KEY=<schedule_id>:<due_at>:<attempt>. Let also make a wrapper that writes to a file with the name containing <schedule_id>-<due_at>-<attempt>, it writes at start before executing the actual command one line with the current time (local). and at the end a line for the exit code
WHat do you make of that
~~~
