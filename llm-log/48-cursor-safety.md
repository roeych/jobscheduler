# 48. How safe is the run cursor line?

- **Commit:** none (analysis); the fix is in entry 49
- **Outcome:** Probed with crafted cursors: no SQL injection and no data leak, but a cursor of 2^63 or more gave a 500 (SQLite integer overflow).

## Prompt (verbatim)

~~~text
how safe is this (service.py +175): stmt = stmt.where(Run.id < int(_decode(cursor)))
~~~
