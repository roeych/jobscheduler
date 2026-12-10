# 34. Alternatives to a Python wrapper; what to do about a still-running orphan

- **Commit:** led to `84fab3e`
- **Outcome:** Claude proposed writing the two lines from the `sh` it already spawns (no extra interpreter), and an `flock` held by the job's process tree to tell a live job from a dead one.

## Prompt (verbatim)

~~~text
what other options do we have, running all job in python is excessive a bit, or is it not?
 "adopting" a still-running orphan  - what can we do about it ?
Ok on the rest
~~~
