"""Minimal in-process metrics, exposed in Prometheus text format (no client library).

Counters are per process (they reset on restart, as Prometheus counters do); gauges are computed
at scrape time.
"""

from __future__ import annotations

import math
from collections import defaultdict

# Start delay buckets, in seconds.
DELAY_BUCKETS = (0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0, math.inf)

COUNTERS: dict[str, str] = {
    "jobscheduler_runs_total": "Run rows closed by this process, by final status.",
    "jobscheduler_claim_failures_total": "Schedule claims rolled back due to an error.",
    "jobscheduler_record_failures_total": "Runs whose result could not be recorded.",
    "jobscheduler_stuck_runs_closed_total": "Stuck runs closed at the next occurrence.",
    "jobscheduler_recovered_runs_total": "Interrupted runs re-run after a restart.",
    "jobscheduler_adopted_runs_total": "Jobs found still running at startup and adopted.",
    "jobscheduler_schedules_auto_paused_total": "Schedules auto-paused (due times not computable).",
}


def _labels(labels: dict[str, str]) -> str:
    if not labels:
        return ""
    return "{" + ",".join(f'{k}="{v}"' for k, v in sorted(labels.items())) + "}"


def _num(v: float) -> str:
    return "+Inf" if v == math.inf else repr(float(v)) if isinstance(v, float) else str(v)


class Metrics:
    def __init__(self) -> None:
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], int] = defaultdict(int)
        self._delay_buckets = [0] * len(DELAY_BUCKETS)
        self._delay_sum = 0.0
        self._delay_count = 0

    def inc(self, name: str, n: int = 1, **labels: str) -> None:
        assert name in COUNTERS, name
        if n == 0:
            return
        self._counters[(name, tuple(sorted(labels.items())))] += n

    def observe_start_delay(self, seconds: float) -> None:
        for i, bound in enumerate(DELAY_BUCKETS):
            if seconds <= bound:
                self._delay_buckets[i] += 1
        self._delay_sum += seconds
        self._delay_count += 1

    def value(self, name: str, **labels: str) -> int:
        """Current counter value (tests)."""
        return self._counters.get((name, tuple(sorted(labels.items()))), 0)

    def render(self, gauges: list[tuple[str, str, dict[str, str], float]]) -> str:
        """`gauges`: (name, help, labels, value) computed by the caller at scrape time."""
        lines: list[str] = []
        seen: set[str] = set()
        for name, help_, labels, value in gauges:
            if name not in seen:
                lines += [f"# HELP {name} {help_}", f"# TYPE {name} gauge"]
                seen.add(name)
            lines.append(f"{name}{_labels(labels)} {_num(value)}")
        for name, help_ in COUNTERS.items():
            lines += [f"# HELP {name} {help_}", f"# TYPE {name} counter"]
            samples = [
                (dict(lbl), v) for (n, lbl), v in sorted(self._counters.items()) if n == name
            ]
            if not samples:
                samples = [({}, 0)] if name != "jobscheduler_runs_total" else []
            lines += [f"{name}{_labels(lbl)} {v}" for lbl, v in samples]
        h = "jobscheduler_start_delay_seconds"
        lines += [
            f"# HELP {h} Due time to process spawn, for runs claimed by the scheduler tick.",
            f"# TYPE {h} histogram",
        ]
        lines += [
            f'{h}_bucket{{le="{_num(b)}"}} {c}'
            for b, c in zip(DELAY_BUCKETS, self._delay_buckets, strict=True)
        ]
        lines += [f"{h}_sum {self._delay_sum!r}", f"{h}_count {self._delay_count}"]
        return "\n".join(lines) + "\n"
