# 21. Create the GitHub repo, push, add CI

- **Commit:** `c55e206` (CI), `ed09f53` (action versions)
- **Outcome:** Private repo `roeych/jobscheduler`, branch renamed to `main`. CI runs ruff and all tests on Python 3.12 and 3.13; green. **Partial failure:** the first plain `git push` failed (no git credential helper); pushed through `gh` as a one-off helper instead. First CI run warned about Node 20 actions; bumped to v7.

## Prompt (verbatim)

~~~text
create a repo using gh cli, push the code  in the repo. 
then BUild A CI workflow that runs the tests on push. - github actions.
~~~

## Answers to Claude's questions (verbatim)

- **Should the new GitHub repo under roeych be private or public?** → Private (Recommended)
- **What should the repo be called, and which branch should it be pushed as?** → jobscheduler, push as main (Recommended)
