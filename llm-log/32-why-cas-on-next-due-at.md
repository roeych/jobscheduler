# 32. Why does the conditional claim check next_due_at, not just the state?

- **Commit:** none (explanation only)
- **Outcome:** Claude explained that checking `state` alone lets two claims of the same occurrence both succeed (both see the schedule active); comparing `next_due_at` with the value read makes the second one fail.

## Prompt (verbatim)

~~~text
next_due_atConditional claim: _claim() remembers the next_due_at  - why again? shouldn't it check the status only?
~~~
