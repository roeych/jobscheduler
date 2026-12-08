# 12. Walk through Scheduler.tick

- **Commit:** `4a9fd5e`
- **Outcome:** Found a real bug: a cron that is valid syntax but never fires (`0 0 31 2 *`) gave a 500 on create and could stall every tick. Also `now` read before the lock, and misleading `missed` wording. All fixed.

## Prompt (verbatim)

~~~text
walk me through Scheduler.tick - make sure the logic adds up
~~~
