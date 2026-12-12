# Architecture

The whole of M3 in one diagram: the Compose services, the DAG's tasks in order with the
`stream_analytics` group, what each task reads and writes, and the two readers (the dashboard and
the MCP server) connected as `kestrel_reader`. GitHub draws the diagram below; the same diagram as
a picture: [architecture.png](architecture.png).

"Matches the code" is checked, not hoped: [tests/test_architecture.py](../tests/test_architecture.py)
reads `docker-compose.yml` and the DAG file and fails if a service or a task id is missing from
the diagram, or if the diagram names one that no longer exists.

```mermaid
flowchart LR
    pack[("data pack<br/>kestrel-telemetry-pack-v1<br/>9 batch files + stream_events.json")]

    subgraph stack["Docker Compose project kestrel-m3"]
        direction LR
        airflow-init["airflow-init<br/>one-shot: Airflow's tables, user airflow"]
        airflow-postgres[("airflow-postgres<br/>Airflow metadata")]
        airflow-webserver["airflow-webserver :8080<br/>UI, Trigger, FAIL_ONCE"]

        subgraph airflow-scheduler["airflow-scheduler (LocalExecutor): the DAG kestrel_pipeline, tasks in /opt/kestrel/venv"]
            direction TB
            ingest["ingest<br/>M1 read.load_all()"]
            validate["validate<br/>M2 Pydantic door"]
            clean_integrate["clean_integrate<br/>M1 cleaning, M2 Pandera, M1 integration"]
            warehouse_load["warehouse_load<br/>M2 load_warehouse(), one transaction"]
            subgraph stream_analytics["stream_analytics"]
                direction TB
                create_topics["create_topics"]
                replay["replay<br/>M2 producer, to EOS"]
                consume["consume<br/>M2 consumer, to EOS"]
                spark_analyses["spark_analyses<br/>M2 A1-A9"]
                create_topics --> replay --> consume --> spark_analyses
            end
            metrics["metrics<br/>R1-R3, A10, 11 metrics"]
            dashboard_prep["dashboard_prep<br/>dash_* views, comments, data as of"]
            checks["checks<br/>run-twice, run vs run, reconciliation"]
            ingest --> validate --> clean_integrate --> warehouse_load --> create_topics
            spark_analyses --> metrics --> dashboard_prep --> checks
        end

        files[["output/pipeline/<br/>handoff/*.pkl, silver/, parquet/"]]
        kafka[["kafka :9093<br/>raw, curated, rejected topics"]]
        spark["spark :15003<br/>M2 Spark Connect"]
        postgres[("postgres :5435<br/>warehouse kestrel: 22 tables,<br/>analytics_*, dash_*, ops.pipeline_run<br/>+ database kestrel_synth")]
        adminer["adminer :8082"]
        dashboard["dashboard :8501<br/>Streamlit, 6 pages"]
        ollama["ollama :11435 (profile agent)<br/>qwen2.5:3b, OpenAI-compatible API"]
        pull-model["pull-model (profile agent)<br/>one-shot: downloads the model"]
    end

    mcp["MCP server<br/>python -m kestrel_m3.mcp.server<br/>list_tables, describe_table, run_query"]
    client["MCP client<br/>Claude Desktop, notebook 03"]
    agent["B1 · analyst agent<br/>kestrel_m3.agent: Lab 10's loop,<br/>10-case eval set"]
    synthetic["B2 · synthetic day<br/>kestrel_m3.synthetic: Poisson day,<br/>10 planted rogues, M2 run_batch"]

    pack -->|read-only mount| ingest
    pack --> replay
    ingest -->|bronze.pkl| files
    validate -->|door.pkl| files
    clean_integrate -->|silver, canonical, contracts.pkl| files
    files --> warehouse_load
    warehouse_load -->|writes as kestrel| postgres
    replay -->|raw topic| kafka
    kafka --> consume
    consume -->|stream_activity, fact_rejected_record| postgres
    spark_analyses -.->|runs on| spark
    files --> spark
    spark -->|analytics_a01-a09| postgres
    metrics -->|analytics_a10, analytics_metrics| postgres
    dashboard_prep -->|dash_*, COMMENT ON| postgres
    checks -->|output/checks/run.json| files
    airflow-init --> airflow-postgres
    airflow-webserver --> airflow-postgres
    airflow-scheduler --> airflow-postgres
    adminer --> postgres
    postgres -->|kestrel_reader, read-only| dashboard
    postgres -->|kestrel_reader, read-only| mcp
    mcp <-->|stdio| client
    agent <-->|stdio, MCP| mcp
    agent -->|chat completions, tools| ollama
    pull-model --> ollama
    postgres -->|kestrel_reader: rates and mixes| synthetic
    synthetic -->|the pack, loaded by M2's batch into kestrel_synth; R1-R3| postgres
```

## How to read it

The [warehouse inventory](warehouse_inventory.md) lists all 38 tables and materialized views, their inputs, row counts and the Airflow tasks that populate them.

| Part | What it is | Where |
|---|---|---|
| Boxes inside `airflow-scheduler` | the DAG `kestrel_pipeline`: eleven tasks, one chain, the stream and analytics stage as the task group `stream_analytics`. Each task calls one function of `kestrel_m3/pipeline/steps.py`, which calls M1/M2 code | [airflow/dags/kestrel_pipeline.py](../airflow/dags/kestrel_pipeline.py), [orchestration.md](orchestration.md) |
| `output/pipeline/` | how tasks hand data to each other: files (and tables), never XCom | [orchestration.md](orchestration.md) § 2 |
| `postgres` | the warehouse the DAG writes as `kestrel`, the only writer; the database `kestrel_synth` for Bonus 2 | [postgres/init.sql](../postgres/init.sql) |
| `ollama`, `pull-model` | Bonus 1's model server, only with `--profile agent` | [agent_eval.md](agent_eval.md) |
| B1 · analyst agent | Lab 10's agent loop: an MCP client of our server, the model on Ollama, the eval set | [agent_eval.md](agent_eval.md) |
| B2 · synthetic day | learns from the warehouse (as `kestrel_reader`), writes a pack, which M2's own batch loads into `kestrel_synth`; then R1–R3 there | [synthetic.md](synthetic.md) |
| `dashboard`, MCP server | the two readers, both connected as `kestrel_reader` (SELECT only, read-only transactions, 5 s timeout) | [dashboard.md](dashboard.md), [mcp.md](mcp.md) |
| `airflow-postgres` | Airflow's own metadata, a separate server from the warehouse | [decisions.md](decisions.md) S6 |

The MCP server is not a Compose service: an MCP client starts it as a child process over stdio
(Lab 10), on the laptop, and it connects to `postgres` on port 5435.

## Re-drawing the picture

After a change to the diagram, redraw the PNG ([kestrel_m3/architecture.py](../kestrel_m3/architecture.py)):
mermaid-cli with the installed Chrome or Edge, so it downloads no browser. It stores the hash of the
diagram next to the picture, so the test fails until the picture is redrawn.

```
npm install -g @mermaid-js/mermaid-cli       # once (Node.js)
python -m kestrel_m3.architecture             # writes docs/architecture.png
python -m tests.test_architecture
```
