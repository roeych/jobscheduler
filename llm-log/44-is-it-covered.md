# 44. Isn't it covered already? List the kill tests

- **Commit:** none
- **Outcome:** **Pushback.** Claude listed the tests and conceded it had overstated the gap: every part of our code on the `docker compose stop` path is tested; only Docker's own behaviour isn't automated.

## Prompt (verbatim)

~~~text
don't we have it covered yet? list the "kill" tests we have right now
~~~
