# Prompt log

Every prompt typed into Claude Code (Claude Opus/Sonnet) while building this project, in order and
unedited, including ones that failed or produced nothing. Each file has the prompt verbatim, any
answers given to Claude's multiple-choice questions, the outcome (with **Pushback** where Claude's
first answer was overruled and **Failed / Partial failure** where something went wrong), and the
commit it led to.

Not included: CLI commands that are not prompts (`/model` twice, `/context`, `/login`).

| # | Prompt | Commit |
|---|---|---|
| 01 | [Empty prompt](01-empty-prompt.md) | none |
| 02 | [The brief: discuss open questions, write the spec](02-brief-and-spec.md) | `232904c` (the spec was committed together with steps 1–3) |
| 03 | [No orphan cleanup, auth out of scope, capture output](03-no-orphan-cleanup-auth-output.md) | `232904c` (spec change) |
| 04 | [Output: tail only, under 10 KB](04-output-tail-only.md) | `232904c` (spec change) |
| 05 | [Implement steps 1–3](05-implement-1-3.md) | `232904c` |
| 06 | [Commit, with a note of missing tests](06-commit-and-test-note.md) | `232904c` |
| 07 | [Review, then executor and scheduler (steps 4–5)](07-review-then-phases-4-5.md) | `adafb8e` (committed after prompt 10) |
| 08 | [Explain the missed-row cap](08-explain-missed-row-cap.md) | none (explanation only) |
| 09 | [Fix the cron catch-up cost, continue (steps 6–8)](09-cap-fix-and-go-on.md) | `adafb8e` |
| 10 | [Commit; output via files; fix the stuck schedule](10-commit-files-output-stuck-schedule.md) | `adafb8e` (the commit), then `4a9fd5e` |
| 11 | [Stuck run: close it and continue with the current occurrence](11-stuck-close-and-continue.md) | `4a9fd5e` |
| 12 | [Walk through Scheduler.tick](12-walk-through-tick.md) | `4a9fd5e` |
| 13 | [One bad schedule must not fail the tick; busy = long run](13-bad-schedule-and-long-runs.md) | `4a9fd5e` |
| 14 | [Pause a bad schedule; consider per-run claims](14-pause-bad-schedule-consider-per-run-claims.md) | `4a9fd5e` (auto-pause); the analysis led to `0720b6c` |
| 15 | [Commit, then switch to per-schedule claims](15-commit-then-per-schedule-claims.md) | `4a9fd5e` (the commit), then `0720b6c` |
| 16 | [Commit; meter due-to-spawn delay](16-commit-and-meter-start-delay.md) | `0720b6c` (the commit), then `7ac0d53` |
| 17 | [Delay for tick claims only; add /metrics](17-tick-only-delay-and-metrics.md) | `7ac0d53` |
| 18 | [Commit metering and /metrics](18-commit-metrics.md) | `7ac0d53` |
| 19 | [Write DESIGN.md and README.md](19-design-and-readme.md) | `f85b2b7` (committed after prompt 20) |
| 20 | [History retention is not an assumption; drop the exit-code line](20-fix-assumptions-and-commit.md) | `f85b2b7` |
| 21 | [Create the GitHub repo, push, add CI](21-github-repo-and-ci.md) | `c55e206` (CI), `ed09f53` (action versions) |
| 22 | [Save the prompts into llm-log/](22-save-prompt-log.md) | the commit that adds `llm-log/` |
