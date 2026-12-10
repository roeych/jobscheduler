# 37. Don't we already have a job timeout?

- **Commit:** led to `84fab3e`
- **Outcome:** Claude explained the timeout is enforced only by the process that holds the job's handle, so after a restart nothing enforces it for a surviving job; adoption can reuse the timeout as its deadline.

## Prompt (verbatim)

~~~text
dont we already have time out for the job
~~~
