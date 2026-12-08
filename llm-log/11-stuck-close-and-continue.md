# 11. Stuck run: close it and continue with the current occurrence

- **Commit:** `4a9fd5e`
- **Outcome:** **Pushback.** Claude's repair re-ran the stuck occurrence and skipped the current one; changed to close the stuck row as `interrupted` and run the current occurrence. Recorded as the one deliberate exception to at-least-once.

## Prompt (verbatim)

~~~text
Stuck schedule, when it's the next due that recovers the stuck row, it should marked it as interrupted and continue with the current occurence
~~~
