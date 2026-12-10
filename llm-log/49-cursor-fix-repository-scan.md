# 49. Fix the cursor; add a repository module; scan input and DB code

- **Commit:** `1913431` (the repository module; originally `edf5a48`); the cursor fix `47cb119` was not submitted: kept on a local branch, never merged
- **Outcome:** Cursor range check with tests; `repository.py` with a unit of work so the claim stays one transaction; the scan listed 9 issues (the worst: a NUL byte in `command`/`env`/`cwd` left runs stuck at `running`) and asked before fixing.

## Prompt (verbatim)

~~~text
yes, fix it on a separate branch. also, in the same branch, create a repository module that model the reading and writing of entities (e.g - Schedule, Run), we should not have orm statements all over. 
After that - run a scan over the code that handles user input and near the db, make sure it's safe and sound - list the issues before you fix or change anything in response to the scan
~~~
