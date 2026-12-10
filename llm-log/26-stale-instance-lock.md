# 26. Can a killed service leave the instance lock stuck?

- **Commit:** none (explanation only)
- **Outcome:** Claude explained that the kernel releases an `flock` when the process dies, however it dies, and demonstrated it with a SIGKILL.

## Prompt (verbatim)

~~~text
wouldn't a lock on the db file will prevent from another scheduler to run, if the lock wasn't releasd properly because service killed
~~~
