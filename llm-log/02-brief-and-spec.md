# 02. The brief: discuss open questions, write the spec

- **Commit:** `232904c` (the spec was committed together with steps 1–3)
- **Outcome:** Claude restated the task, asked four design questions (answers below), and wrote `docs/SPEC.md`: at-least-once via claim-before-spawn, data model, API, recovery, test plan, build plan.

## Prompt (verbatim)

~~~text
The use case:
We run work on a schedule: test suites at night, licence checks every few minutes, reports every
hour. Today each service has its own timer.

What to build:
An HTTP API plus a scheduler that runs jobs when they are due. A job is a command the caller
registered — a shell command, a script, or a binary available to the service. We care that it ran once,
at the right time, and that you can prove it.

Initial specifications:
• Create, list, read, pause, resume and delete schedules over HTTP. A schedule has a cron
expression or interval, a command to run, a timezone, and optionally environment variables
and a working directory.
• Run jobs when due. Save each run: when it was due, when it started, how long it took, the
exit code, and whether it worked. Success is exit code 0; anything else is a failure.
• Run history per schedule, readable through the API, paginated, newest first.
• Schedules can be exported and imported as JSON, so a team can move them between
environments.
• Survive a restart. Do not lose schedules, do not quietly run work twice.• Pick a guarantee — at-least-once or at-most-once. Write down which, and make the code
match.
    
How do we test it:
  - One test that kills the service mid-run and shows the guarantee still holds. If you write one
test, write this one.

Out of scope:
• Backend only. No user interface.
• Running the scheduler on several machines. Assume one instance.
• Implementing a cron parser
• Hosting. Assume the service is run locally with docker compose up


Let’s discuss open questions and then devise and capture final specifications that will later help us derive a coherent design and straightforward building plan. All assumptions and decisions should be written down.
Lean towards 'at least once' guarantee. 
Use SQL alchemy if valid, asyncio.
Let's arrive to justifiable guarantees, and have a working code ASAP (preferably within 3-4 hours)
~~~

## Answers to Claude's questions (verbatim)

- **Which database should the service use?** → SQLite via aiosqlite (Recommended)
- **After downtime (or a slow tick), what happens to occurrences that were due but missed?** → Coalesce, run once (Recommended)
- **If a run is still going when the next occurrence is due, what should happen?** → Skip and record it (Recommended)
- **What happens to a run that was in flight when the service was killed?** → Re-run it, flagged as attempt 2 (Recommended)
