# 38. Can't the lock prove the process is ours?

- **Commit:** led to `84fab3e`
- **Outcome:** **Pushback.** Claude conceded the lock plus the recorded process group id is enough in practice (a group id isn't reused while the group has members) and named the one remaining gap (a process that left the group but kept the lock), closed on Linux by checking `/proc`.

## Prompt (verbatim)

~~~text
well can't it be proved to be ours by the lock?
~~~
