# 19. Write DESIGN.md and README.md

- **Commit:** `f85b2b7` (committed after prompt 20)
- **Outcome:** `DESIGN.md` (guarantee, decisions, two dropped designs, assumptions, bugs found, where Claude was overruled) and a rewritten `README.md`. Retries with backoff and chaos mode were not built; both are described under "What I did not finish".

## Prompt (verbatim)

~~~text
Create a DESIGN.md document - written for whoever picks this up after you. Your guarantee and why; the
decisions behind it, including two designs you dropped; and the things you assumed
because we didn't say. 

create README.md: how to run it, how to run the tests, the API, and a section "What I did not
finish" — what you would do next.
Here are the nice to have you will need for this (some of them we implemented):


• Retries when a command fails, with a backoff you can explain.
• Capture the command's output and make it readable through the API.
• A /healthz endpoint and basic /metrics.
• A chaos mode that restarts the service and makes commands fail at random. Bugs it found,
and you fixed, are the best thing you can show us.  




Does it hold when it
breaks
Your stated guarantee is actually true. The kill test proves it, and the code
matches the claim
Judgment The decisions you made and why — in the code and in DESIGN.md
Tests Whether they go at the hard parts, not the easy ones
Honesty README and DESIGN.md describe what the code really does
Working with AI What the log shows: where you pushed back on the model instead of taking
the first answer
Code Something we could pick up and change next week
~~~
