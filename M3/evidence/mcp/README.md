# Task 3 evidence

The warehouse MCP server's guards, shown with direct tool calls and no model
(`python -m kestrel_m3.mcp.demo`), on the warehouse of DAG run `run_4_task3` (100,000 sessions).
Read together in [notebooks/03_mcp_guards.ipynb](../../notebooks/03_mcp_guards.ipynb).

| File | Brief deliverable |
|---|---|
| [guard_demo.txt](guard_demo.txt) | the guard demonstration: one good query; refusals for `DROP TABLE fact_session`, two statements in one call, and a write hidden in a CTE; the row cap, the timeout and the other limits; the same DELETE refused by PostgreSQL itself, past the parser; `fact_session` unchanged |
| [calls.jsonl](calls.jsonl) | the server's call log for those calls: one JSON line each, with the time (UTC), tool, arguments (the SQL), status, rows, milliseconds and reason. The live log is `output/mcp/calls.jsonl` (ignored by Git) |

The server: [kestrel_m3/mcp/](../../kestrel_m3/mcp/); how it works: [docs/mcp.md](../../docs/mcp.md).
