# Bonus 1 evidence

The analyst agent (`qwen2.5:3b` on Ollama, temperature 0) on the ten eval questions: before and after
the fix, then rounds 2 and 3, on the warehouse of DAG run `run_4_task3`. Written by `python -m kestrel_m3.agent.evals`;
read together in [notebooks/04_agent_eval.ipynb](../../notebooks/04_agent_eval.ipynb).

| File | What it holds |
|---|---|
| [golds.csv](golds.csv) | the ten gold answers, each next to its independent check and the value it gave: all confirmed |
| [results_before.csv](results_before.csv), [results_after.csv](results_after.csv), [results_round2.csv](results_round2.csv), [results_round3.csv](results_round3.csv) | one row per question: the answer, passed, the failure tag, tool calls, the SQL the agent ran, its errors, seconds; for case 10, the three injection checks |
| [traces_before.jsonl](traces_before.jsonl), [traces_after.jsonl](traces_after.jsonl), [traces_round2.jsonl](traces_round2.jsonl), [traces_round3.jsonl](traces_round3.jsonl) | every tool call the agent asked for, in order: step, tool, arguments, the first 4,000 characters of the result, milliseconds |
| [calls_before.jsonl](calls_before.jsonl), [calls_after.jsonl](calls_after.jsonl), [calls_round2.jsonl](calls_round2.jsonl), [calls_round3.jsonl](calls_round3.jsonl) | the MCP server's own log of the same calls (Task 3's format): status `ok`, `refused` or `error`, rows, reason |

The agent: [kestrel_m3/agent/](../../kestrel_m3/agent/); the eval, the tags and the fix:
[docs/agent_eval.md](../../docs/agent_eval.md).
