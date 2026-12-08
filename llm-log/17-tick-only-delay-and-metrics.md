# 17. Delay for tick claims only; add /metrics

- **Commit:** `7ac0d53`
- **Outcome:** **Pushback.** Claude's metering included recovery re-runs (whose delay is downtime); changed to tick claims only. Hand-written Prometheus `/metrics`. **Partial failure:** Claude's live check left a test server running (`kill %1` hit the wrong process); Claude found and stopped it.

## Prompt (verbatim)

~~~text
the delay is measured in tick, never on recovery
add a basic /metrics endpoint
~~~
