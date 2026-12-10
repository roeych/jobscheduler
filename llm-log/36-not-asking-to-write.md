# 36. We hadn't concluded: Docker for now, maybe a Linux host later

- **Commit:** led to `84fab3e`
- **Outcome:** **Pushback.** Claude stopped, explained the real choice (should a job survive a restart of the scheduler?) and how Docker, systemd and a bare host differ, and recommended jobs dying with the scheduler for now.

This prompt followed a rejected tool call, which the transcript records as `[Request interrupted by user for tool use]`.

## Prompt (verbatim)

~~~text
was not asking to write anything, we haven't concluded - assume we need this running in docker for now, but it may be run on a linux host for example.
~~~
