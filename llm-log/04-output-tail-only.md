# 04. Output: tail only, under 10 KB

- **Commit:** `232904c` (spec change)
- **Outcome:** **Pushback.** Claude had specified keeping the first 256 KiB (the head); changed to the last 8 KiB per stream.

## Prompt (verbatim)

~~~text
 Output capture - we only want the tail of the output < 10Kb
~~~
