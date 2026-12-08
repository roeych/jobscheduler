# 10. Commit; output via files; fix the stuck schedule

- **Commit:** `adafb8e` (the commit), then `4a9fd5e`
- **Outcome:** Committed steps 4–8. Output moved from in-memory pipe buffers to per-run files tailed on demand. Stuck-run repair added (Claude's first version re-ran the stuck occurrence and skipped the current one; changed in the next prompt).

## Prompt (verbatim)

~~~text
Yes. and then: 
Instead buffering job output use temporary files and tail them when needed.
Stuck schedule - we need to fix that, is it logged? can we make the next occurance fixed it?
~~~
