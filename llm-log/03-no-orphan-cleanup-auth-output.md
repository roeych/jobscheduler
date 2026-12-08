# 03. No orphan cleanup, auth out of scope, capture output

- **Commit:** `232904c` (spec change)
- **Outcome:** **Pushback.** Claude's spec killed leftover child processes by pid on restart; dropped (pid reuse risk). Auth removed; output capture added to the spec (Claude chose a 256 KiB head, corrected in the next prompt).

## Prompt (verbatim)

~~~text
Do not clean orphan on restart, we either on a container which wont matter or don't want to kill unrelated processes
Auth is out of scope for now. history is kept forever is fine at the moment.
We should capture the command / job  stdout/stderror
~~~
