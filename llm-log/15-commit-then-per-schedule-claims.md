# 15. Commit, then switch to per-schedule claims

- **Commit:** `4a9fd5e` (the commit), then `0720b6c`
- **Outcome:** Claims now run one transaction per schedule; a failed claim rolls back only that schedule.

## Prompt (verbatim)

~~~text
commit first, then switch to per-schedule claims
~~~
