# Prompt log

Every prompt typed into Claude Code (Claude Opus/Sonnet) while building this project, in order and
unedited, including ones that failed or produced nothing. Each file has the prompt verbatim, any
answers given to Claude's multiple-choice questions, the outcome (with **Pushback** where Claude's
first answer was overruled and **Failed / Partial failure** where something went wrong), and the
commit it led to.

Not included: CLI commands that are not prompts (such as `/model`, `/context`, `/login`), and the
transcript's `[Request interrupted by user for tool use]` marker, which is noted in entry 36 instead.

The log ends at entry 49. Later prompts are not included.

Commits are cited by the hash they have on `main` now; where a commit was later reworded or squashed,
the entry says so. Some work was done but deliberately **not submitted**: the range check on the run
cursor (entry 49) is marked "not submitted"; its code is not on `main`. Of the pull requests,
only #1 and #5 reached `main`.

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
| 21 | [Build a CI workflow (no reply)](21-ci-only-no-reply.md) | none |
| 22 | [Create the GitHub repo, push, add CI](22-github-repo-and-ci.md) | `c55e206` (CI), `ed09f53` (action versions) |
| 23 | [Save the prompts into llm-log/](23-save-prompt-log.md) | `7157738` |
| 24 | [Commit and push the prompt log](24-commit-and-push-log.md) | `7157738` |
| 25 | [Retry the push](25-retry-push.md) | `7157738` (pushed) |
| 26 | [Can a killed service leave the instance lock stuck?](26-stale-instance-lock.md) | none (explanation only) |
| 27 | [Can a paused or deleted schedule still be claimed?](27-paused-or-deleted-claim.md) | none (analysis); led to `f276716` |
| 28 | [Add the conditional claim and its test](28-add-conditional-claim.md) | `f276716` (originally `f91ca1b`, reworded in entry 45) |
| 29 | [Commit on a new branch; don't push unless asked](29-commit-on-new-branch.md) | `f276716` (committed then as `f91ca1b` on `conditional-claim`) |
| 30 | [Don't update llm-log yet](30-no-log-update.md) | none |
| 31 | [What would exactly-once take?](31-exactly-once-brainstorm.md) | none (brainstorm only) |
| 32 | [Why does the conditional claim check next_due_at, not just the state?](32-why-cas-on-next-due-at.md) | none (explanation only) |
| 33 | [JOB_RUN_KEY and a status-file wrapper: what do you make of it?](33-job-run-key-and-status-file.md) | led to `84fab3e` |
| 34 | [Alternatives to a Python wrapper; what to do about a still-running orphan](34-alternatives-and-adoption.md) | led to `84fab3e` |
| 35 | [We run it in a Docker container](35-we-run-in-docker.md) | led to `84fab3e` |
| 36 | [We hadn't concluded: Docker for now, maybe a Linux host later](36-not-asking-to-write.md) | led to `84fab3e` |
| 37 | [Don't we already have a job timeout?](37-timeout-exists.md) | led to `84fab3e` |
| 38 | [Can't the lock prove the process is ours?](38-lock-as-proof.md) | led to `84fab3e` |
| 39 | [Stash the changes for now](39-stash-changes.md) | none |
| 40 | [OK, let's do it; repeat the plan first](40-repeat-plan.md) | none (plan only) |
| 41 | [Go ahead; come back when done and tests pass](41-go-ahead.md) | `84fab3e` (committed as `e610b9c`, squashed in entry 45) |
| 42 | [What would an end-to-end SIGTERM test look like?](42-what-sigterm-test-looks-like.md) | none (explanation only) |
| 43 | [Add both tests and commit](43-add-sigterm-tests.md) | `84fab3e` (committed as `b64f392`, squashed in entry 45) |
| 44 | [Isn't it covered already? List the kill tests](44-is-it-covered.md) | none |
| 45 | [Combine the last 3 commits into 2, reword](45-combine-commits.md) | `f276716`, `84fab3e` |
| 46 | [Push and open a PR](46-push-and-pr.md) | PR #1, merged as `772a39a` |
| 47 | [Does CI run these tests?](47-does-ci-run-them.md) | none |
| 48 | [How safe is the run cursor line?](48-cursor-safety.md) | none (analysis); the fix is in entry 49 |
| 49 | [Fix the cursor; add a repository module; scan input and DB code](49-cursor-fix-repository-scan.md) | `1913431` (the repository module; originally `edf5a48`); the cursor fix `47cb119` was not submitted: kept on a local branch, never merged |
