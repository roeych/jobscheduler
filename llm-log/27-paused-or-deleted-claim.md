# 27. Can a paused or deleted schedule still be claimed?

- **Commit:** none (analysis); led to `f276716`
- **Outcome:** Claude walked through the claim: the in-process lock plus re-reading the schedule prevent it within the process, but SQLite has no row locks, and a writer outside the lock could slip in. It proposed making the claim conditional in the database.

## Prompt (verbatim)

~~~text
would it possible to run a deleted or paused schedule after it was marked as one? for example does the claim procedure hold a row lock or what ?
~~~
