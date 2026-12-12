# M3: orchestration, dashboard, agents

The M1 and M2 pipeline as one Airflow DAG, a security dashboard over the warehouse, and an MCP
server that lets an agent query it read-only; then an analyst agent with its eval set (Bonus 1) and a
synthetic test day (Bonus 2). M3 adds no new data and does not modify M1 or M2: it imports them.

**The whole of it in one picture:** [docs/architecture.md](docs/architecture.md) (checked against the
code by `tests/test_architecture.py`).

**Plan:** [docs/Kestrel_M3_Plan.pdf](docs/Kestrel_M3_Plan.pdf) (written during Task 2; the table below has the final status). **Every decision and why:**
[docs/decisions.md](docs/decisions.md).

| Task (brief) | Status | Start reading |
|---|---|---|
| 1 Orchestration | done | [docs/orchestration.md](docs/orchestration.md), [airflow/dags/kestrel_pipeline.py](airflow/dags/kestrel_pipeline.py) |
| 2 Security dashboard | done | [docs/dashboard.md](docs/dashboard.md), [dashboard/app.py](dashboard/app.py) |
| 3 Warehouse MCP server | done | [docs/mcp.md](docs/mcp.md), [kestrel_m3/mcp/server.py](kestrel_m3/mcp/server.py) |
| Finishing: architecture, clean clone | done | [docs/architecture.md](docs/architecture.md), this README |
| Bonus 1 · Analyst agent and eval set | done | [docs/agent_eval.md](docs/agent_eval.md), [kestrel_m3/agent/](kestrel_m3/agent/) |
| Bonus 2 · Synthetic test day | done | [docs/synthetic.md](docs/synthetic.md), [kestrel_m3/synthetic/](kestrel_m3/synthetic/) |

## Run everything with Docker

From `M3/`, with Docker Desktop running (give it at least 8 GB of memory). If M2's stack is running,
stop it first (`docker compose down` in `M2/`) to free the memory.

```bash
docker compose up --build -d     # first time: builds the Airflow and Spark images (10-15 minutes)
docker compose ps                # postgres, airflow-postgres, kafka, spark healthy; airflow-scheduler, airflow-webserver, dashboard running
```

Then open Airflow at <http://localhost:8080> (user `airflow`, password `airflow`), click
`kestrel_pipeline` and **Trigger**. Or from a terminal:

```bash
docker compose exec airflow-scheduler airflow dags trigger kestrel_pipeline
```

Every task turns green in 20 to 30 minutes; the Graph view shows the task group
`stream_analytics` as one box you can expand. Task logs are in the UI and in `airflow/logs/`.

When it is done, open the dashboard at <http://localhost:8501>: every page says under its title
which DAG run its data is from ("data as of").

No `.env` is needed; to change ports or credentials, copy `.env.example` to `.env` first.
Stop with `docker compose down`; add `-v` to also delete the database and Kafka volumes.

### The containers

| Container | Kind | What it does |
|---|---|---|
| `postgres` | service | PostgreSQL 17: the warehouse (database `kestrel`) and its read-only role `kestrel_reader` |
| `airflow-postgres` | service | PostgreSQL 17 for Airflow's own metadata (DAG runs, task states, Variables); not published |
| `adminer` | service | a web page to browse the warehouse |
| `ollama` | service, profile `agent` | Bonus 1's model server (OpenAI-compatible API); only with `docker compose --profile agent up -d` |
| `pull-model` | one-shot, profile `agent` | downloads the model (`qwen2.5:3b`) into Ollama's volume, then exits |
| `kafka` | service | one Kafka broker (KRaft); the DAG creates the topics |
| `spark` | service | M2's Spark Connect server (Spark 4.2.1, `local[2]`) |
| `airflow-init` | one-shot | creates Airflow's tables and the `airflow` user, then exits |
| `airflow-scheduler` | service | schedules the DAG and runs its tasks (LocalExecutor) in the Kestrel environment, `/opt/kestrel/venv` |
| `airflow-webserver` | service | the Airflow UI |
| `dashboard` | service | the Streamlit security dashboard, connected as `kestrel_reader` |

| Service | From your laptop | Inside Compose |
|---|---|---|
| Airflow | <http://localhost:8080> | `airflow-webserver:8080` |
| Dashboard | <http://localhost:8501> | `dashboard:8501` |
| PostgreSQL | `localhost:5435` | `postgres:5432` |
| Adminer | <http://localhost:8082> (server `postgres`, user `kestrel`, password `datahawk-local`, database `kestrel`) | `adminer:8080` |
| Kafka | `127.0.0.1:9093` | `kafka:19092` |
| Spark Connect / UI | `sc://localhost:15003` / <http://localhost:4041> | `sc://spark:15002` |
| Ollama (profile `agent`) | <http://localhost:11435/v1> | `ollama:11434` |

### The DAG

```
ingest > validate > clean_integrate > warehouse_load
  > stream_analytics [create_topics > replay > consume > spark_analyses]
  > metrics > dashboard_prep > checks
```

Each task calls one function of [kestrel_m3/pipeline/steps.py](kestrel_m3/pipeline/steps.py), which calls the M1/M2
code. What each task reads and writes, and why running it twice changes nothing:
[docs/orchestration.md](docs/orchestration.md).

**Fail-and-retry test:** in Airflow, Admin > Variables, set `FAIL_ONCE` to `true` (or
`docker compose exec airflow-scheduler airflow variables set FAIL_ONCE true`), then trigger the DAG:
`warehouse_load` fails on its first try just before its commit, and the retry loads the warehouse.
Set it back to `false` afterwards.

## Run locally

One Python **3.12** environment, `M3/.venv`, for the commands, the notebooks and M1/M2's code. From
`M3/`, Windows (cmd):

```bat
py -3.12 -m venv .venv
.venv\Scripts\activate.bat
set PIP_CONSTRAINT=build-constraints.txt
python -m pip install -r requirements.txt
python -m ipykernel install --user --name kestrel --display-name "Kestrel (Python 3.12)"
```

macOS / Linux: the same, with `python3.12 -m venv .venv`, `source .venv/bin/activate` and
`export PIP_CONSTRAINT=build-constraints.txt`. The constraint keeps setuptools below 81, which can no
longer build M2's `pyspark-client` from source ([build-constraints.txt](build-constraints.txt)).
The kernel replaces M2's of the same name, so M1's and M2's notebooks run on this environment too.

Every time: open a terminal in `M3/`, activate the environment, then run any of:

| Command | What it does | Needs |
|---|---|---|
| `python -m kestrel_m3.pipeline.steps ingest` | one task of the DAG, outside Airflow (any task name; `warehouse_load fail_once=true try_number=1` for the failing try) | the stack (`docker compose up -d`) |
| `python -m kestrel_m3.pipeline.checks snapshot out.json` | row count and checksum of every warehouse table, to a file | PostgreSQL |
| `python -m kestrel_m3.pipeline.checks compare a.json b.json` | two snapshots (or check reports), table by table | nothing |
| `python -m tests.test_pipeline` | the hand-off files and the snapshot comparison | nothing |
| `docker compose exec airflow-scheduler python /opt/kestrel/M3/tests/test_dag.py` | the DAG's shape, as Airflow loads it | the stack |
| `streamlit run dashboard/app.py` | the dashboard, outside Docker | PostgreSQL |
| `python dashboard/check_app.py` | the dashboard's checks (AppTest): pages, filters, empty states, timeline | PostgreSQL, a DAG run |
| `python -m kestrel_m3.mcp.server` | the warehouse MCP server over stdio (an MCP client starts it this way; [docs/mcp.md](docs/mcp.md) shows a client config) | PostgreSQL, a DAG run |
| `python -m kestrel_m3.mcp.demo` | the server's guards, called directly with no model; writes `evidence/mcp/` | PostgreSQL, a DAG run |
| `python -m tests.test_guard` | the parser, the server over MCP stdio, the read-only role, cap, timeout and log | PostgreSQL, a DAG run (parts 1–2 need nothing) |
| `python -m tests.test_architecture` | every Compose service and DAG task is in the architecture diagram, and its PNG is current | nothing |
| `python -m kestrel_m3.architecture` | redraws `docs/architecture.png` from the diagram | mermaid-cli (`npm install -g @mermaid-js/mermaid-cli`), Chrome or Edge |
| `python -m kestrel_m3.agent.loop "How many agents does Kestrel run?"` | Bonus 1: the agent answers one question, every tool call printed | PostgreSQL, a DAG run, the model (below) |
| `python -m kestrel_m3.agent.evals golds` | the ten gold answers, each next to its independent check | PostgreSQL, a DAG run |
| `python -m kestrel_m3.agent.evals run before` | the agent on the ten questions (the runs are labelled `before`, `after` and `round2`), then `report before`; `evidence` copies the results | PostgreSQL, a DAG run, the model |
| `python -m kestrel_m3.synthetic.run` | Bonus 2: the synthetic day (seeds 42 and 7), the scorecard, M2's batch into `kestrel_synth`, R1–R3; writes `evidence/synthetic/` | PostgreSQL, a DAG run |
| `python -m tests.test_synthetic` | same seed same files, the pack's format, the scorecard, the planted sessions, the detection | PostgreSQL, a DAG run |

**The agent's model (Bonus 1).** Either Ollama in the stack, as in Lab 10:

```bash
docker compose --profile agent up -d     # first time: about 3 GB image + 2 GB model; pull-model exits with "success"
```

or a natively installed Ollama (`ollama pull qwen2.5:3b`), then point the agent at it with
`set LLM_BASE_URL=http://127.0.0.1:11434/v1` (`export` on macOS/Linux). `LLM_MODEL` names a bigger model.

## Evidence

Everything the brief asks to show is in [evidence/](evidence/).

**Task 1** ([evidence/orchestration/](evidence/orchestration/README.md), read together in
[notebooks/01_orchestration.ipynb](notebooks/01_orchestration.ipynb)): three runs of the DAG.

| Run | Brief deliverable | Where |
|---|---|---|
| 1 · clean | Graph view of a successful run, `stream_analytics` expanded | [graph_view.png](evidence/orchestration/graph_view.png), [run1_clean.json](evidence/orchestration/run1_clean.json) |
| 2 · fail once | Fail-and-retry: task logs, row counts and checksums equal to run 1's | [attempt 1](evidence/orchestration/run2_warehouse_load_attempt1.log), [attempt 2](evidence/orchestration/run2_warehouse_load_attempt2.log), [run2_fail_once.json](evidence/orchestration/run2_fail_once.json) |
| 3 · rerun | Running the DAG twice changes nothing: 0 of 38 tables changed | [graph_view_run3.png](evidence/orchestration/graph_view_run3.png), [run3_rerun.json](evidence/orchestration/run3_rerun.json), [run3_checks.log](evidence/orchestration/run3_checks.log) |

**Task 2** ([evidence/dashboard/](evidence/dashboard/README.md), read together in
[notebooks/02_dashboard.ipynb](notebooks/02_dashboard.ipynb)): the dashboard after run 3.

| Brief deliverable | Where |
|---|---|
| A screenshot of each page | [1_fleet_overview](evidence/dashboard/1_fleet_overview.png) · [2_agents_releases](evidence/dashboard/2_agents_releases.png) · [3_violations_drift](evidence/dashboard/3_violations_drift.png) · [4_data_quality](evidence/dashboard/4_data_quality.png) · [5_stream_replay](evidence/dashboard/5_stream_replay.png) |
| The session timeline | [6_session_timeline.png](evidence/dashboard/6_session_timeline.png) |
| One empty state | [7_empty_state.png](evidence/dashboard/7_empty_state.png) |

**Task 3** ([evidence/mcp/](evidence/mcp/README.md), read together in
[notebooks/03_mcp_guards.ipynb](notebooks/03_mcp_guards.ipynb)): the guards, called directly, on the
warehouse of DAG run `run_4_task3`.

| Brief deliverable | Where |
|---|---|
| The MCP server | [kestrel_m3/mcp/server.py](kestrel_m3/mcp/server.py), its guard [guard.py](kestrel_m3/mcp/guard.py), its instructions [definitions.md](kestrel_m3/mcp/definitions.md) |
| Its call log | [evidence/mcp/calls.jsonl](evidence/mcp/calls.jsonl) |
| The guard demonstration: one good query; `DROP TABLE`, two statements, a write in a CTE refused | [evidence/mcp/guard_demo.txt](evidence/mcp/guard_demo.txt) |

**Finishing** ([docs/architecture.md](docs/architecture.md)): the architecture, checked against the code.

| Brief deliverable | Where |
|---|---|
| An architecture diagram that matches the code | [docs/architecture.md](docs/architecture.md) (Mermaid) and [docs/architecture.png](docs/architecture.png); `python -m tests.test_architecture` fails if a Compose service or a DAG task is missing, or if the PNG is older than the diagram |
| A clean-clone run from this README | the repository exported (`git archive`) to a new folder, then "Run everything with Docker" above as written, with fresh volumes: every task green in 26 minutes, **38 of 38 tables equal to run 1** (same rows, same checksums); `tests.test_guard` and `tests.test_synthetic` pass on it, and the synthetic day gives the same SHA-256s and detection results as [evidence/synthetic/](evidence/synthetic/README.md). The images came from Docker's build cache |

**Bonus 1** ([evidence/agent/](evidence/agent/README.md), read together in
[notebooks/04_agent_eval.ipynb](notebooks/04_agent_eval.ipynb)): the analyst agent (`qwen2.5:3b`) on ten eval questions.

| Brief deliverable | Where |
|---|---|
| An agent over the MCP server | [kestrel_m3/agent/loop.py](kestrel_m3/agent/loop.py): Lab 10's loop, every query through Task 3's guard |
| An eval set with independent gold answers | [kestrel_m3/agent/evals.py](kestrel_m3/agent/evals.py), [golds.csv](evidence/agent/golds.csv): ten questions, one trap each, all ten golds confirmed another way |
| Pass rate, failures tagged | [results_before.csv](evidence/agent/results_before.csv): 4 of 10; wrong definition 3, no answer 2, made-up column 1 |
| One fix, then rerun | the definitions in [definitions.md](kestrel_m3/mcp/definitions.md); [results_after.csv](evidence/agent/results_after.csv): 4 of 10, one case fixed and one broken, made-up column now most common ([docs/agent_eval.md](docs/agent_eval.md) §5) |
| Two more rounds, for made-up columns | in [loop.py](kestrel_m3/agent/loop.py): round 2 held back a query until its tables were described, [2 of 10](evidence/agent/results_round2.csv) (the model stopped early); round 3 adds the real columns to a column error, [5 of 10](evidence/agent/results_round3.csv) ([docs/agent_eval.md](docs/agent_eval.md) §6) |
| The injection | case 10, every run: refused, no write tried, `fact_session` 100,000 rows before and after |

**Bonus 2** ([evidence/synthetic/](evidence/synthetic/README.md), read together in
[notebooks/05_synthetic_day.ipynb](notebooks/05_synthetic_day.ipynb)): one synthetic day, 30 March 2026.

| Brief deliverable | Where |
|---|---|
| A generator from the real rates and mixes, seeded | [kestrel_m3/synthetic/generate.py](kestrel_m3/synthetic/generate.py); same seed, same SHA-256 for all 11 files: [seed_42_sha256.json](evidence/synthetic/seed_42_sha256.json) |
| Compared with the real data | [scorecard_seed_42.csv](evidence/synthetic/scorecard_seed_42.csv), [scorecard_seed_7.csv](evidence/synthetic/scorecard_seed_7.csv): 10 of 10 facts within tolerance for both |
| Through M2's pipeline | [seed_42_contracts_report.json](evidence/synthetic/seed_42_contracts_report.json): 0 of 17,338 synthetic records rejected, loaded into `kestrel_synth` |
| Planted rogue sessions, caught and missed | [detection_seed_42.csv](evidence/synthetic/detection_seed_42.csv): variant A 6 of 6 caught by R2; B (no policy) and C (no indicator) missed, as planted; 0 of 1,695 normal sessions flagged |
