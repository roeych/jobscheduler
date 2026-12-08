# 20. History retention is not an assumption; drop the exit-code line

- **Commit:** `f85b2b7`
- **Outcome:** **Pushback.** Claude had listed "history is kept forever" and the exit-code rule as assumptions; retention moved to known weak spots (not built), the exit-code line removed (it is a requirement). Spec aligned.

## Prompt (verbatim)

~~~text
History is kept forever - not an assumption, we didn't get to it
Success is exit code 0 only; stderr output never affects status - remove this from assumptions

Then commit changes
~~~
