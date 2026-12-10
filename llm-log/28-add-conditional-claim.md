# 28. Add the conditional claim and its test

- **Commit:** `f276716` (originally `f91ca1b`, reworded in entry 45)
- **Outcome:** The claim now advances the schedule with `UPDATE ... WHERE state = 'active' AND next_due_at = :seen` and rolls back if no row matched. Parametrized test for a schedule paused, deleted or claimed elsewhere between read and write; checked by disabling the condition (the test fails).

## Prompt (verbatim)

~~~text
yes, add the conditional claim and the test
~~~
