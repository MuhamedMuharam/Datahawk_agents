# M3: orchestration, dashboard, agents

The M1 and M2 pipeline as one Airflow DAG, a security dashboard over the warehouse, and an MCP
server that lets an agent query it read-only. M3 adds no new data and does not modify M1 or M2: it
imports them.

**Plan:** [docs/Kestrel_M3_Plan.pdf](docs/Kestrel_M3_Plan.pdf). **Every decision and why:**
[docs/decisions.md](docs/decisions.md).

| Task (brief) | Status | Start reading |
|---|---|---|
| 1 Orchestration | done | [docs/orchestration.md](docs/orchestration.md), [airflow/dags/kestrel_pipeline.py](airflow/dags/kestrel_pipeline.py) |
| 2 Security dashboard | done | [docs/dashboard.md](docs/dashboard.md), [dashboard/app.py](dashboard/app.py) |
| 3 Warehouse MCP server | done | [docs/mcp.md](docs/mcp.md), [kestrel_m3/mcp/server.py](kestrel_m3/mcp/server.py) |
| Bonus 1 · 2 | | |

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

Every task turns green in about 20 minutes; the Graph view shows the task group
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
