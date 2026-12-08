# 16. Commit; meter due-to-spawn delay

- **Commit:** `0720b6c` (the commit), then `7ac0d53`
- **Outcome:** Added `start_delay_ms` and `claimed_at` per run, and a WARNING above a threshold (Claude also metered recovery re-runs; changed in the next prompt).

## Prompt (verbatim)

~~~text
yeas commit. 
We should meter the delay between due and actual spwaning
~~~
