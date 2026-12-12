# Architecture

The whole of M3 in one diagram: the Compose services, the DAG's eleven tasks in order with the
`stream_analytics` group, and the two readers (the dashboard and the MCP server) connected as
`kestrel_reader`. Every arrow points the way data goes. What each task reads and writes is in the
table under the diagram, so the picture stays simple. GitHub draws the diagram below; the same
diagram as a picture: [architecture.png](architecture.png).

"Matches the code" is checked, not hoped: [tests/test_architecture.py](../tests/test_architecture.py)
reads `docker-compose.yml` and the DAG file and fails if a service or a task id is missing from
the diagram, or if the diagram names one that no longer exists.

```mermaid
---
config:
  flowchart:
    subGraphTitleMargin:
      top: 6
      bottom: 26
---
flowchart TB
    pack[("data pack<br/>kestrel-telemetry-pack-v1")]

    subgraph stack["Docker Compose project kestrel-m3"]
        direction TB
        subgraph airflow-scheduler["airflow-scheduler: the DAG kestrel_pipeline&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;"]
            direction LR
            ingest["ingest"]
            validate["validate"]
            clean_integrate["clean_integrate"]
            warehouse_load["warehouse_load"]
            subgraph stream_analytics["stream_analytics"]
                create_topics["create_topics"]
                replay["replay"]
                consume["consume"]
                spark_analyses["spark_analyses"]
            end
            metrics["metrics"]
            dashboard_prep["dashboard_prep"]
            checks["checks"]
            ingest --> validate --> clean_integrate --> warehouse_load --> create_topics --> replay --> consume --> spark_analyses --> metrics --> dashboard_prep --> checks
        end
        subgraph airflow-services["Airflow's own services"]
            airflow-webserver["airflow-webserver :8080<br/>Airflow UI"]
            airflow-init["airflow-init<br/>one-time setup"]
            airflow-postgres[("airflow-postgres<br/>Airflow's own database")]
        end
        files[["output/pipeline/<br/>files between tasks"]]
        kafka[["kafka<br/>stream topics"]]
        spark["spark<br/>Spark analyses"]
        postgres[("postgres :5435<br/>the warehouse")]
        dashboard["dashboard :8501<br/>Streamlit"]
        adminer["adminer :8082<br/>database browser"]
        subgraph model["Bonus 1's model (profile agent)"]
            pull-model["pull-model<br/>downloads the model"]
            ollama["ollama :11435<br/>qwen2.5:3b"]
        end
    end

    subgraph laptop["outside Docker, on the laptop"]
        mcp["MCP server<br/>3 guarded tools"]
        client["MCP client"]
        agent["Bonus 1: analyst agent"]
        synthetic["Bonus 2: synthetic day"]
    end

    pack --> airflow-scheduler
    airflow-scheduler --> files
    airflow-scheduler --> kafka
    airflow-scheduler --> spark
    airflow-scheduler -->|the only writer| postgres
    airflow-webserver --> airflow-postgres
    airflow-init --> airflow-postgres
    postgres -->|kestrel_reader, read-only| dashboard
    postgres -->|kestrel_reader, read-only| mcp
    postgres --> adminer
    mcp --> client
    mcp --> agent
    pull-model --> ollama
    ollama --> agent
    postgres <-->|kestrel_synth| synthetic
```

(The spaces at the end of the scheduler's title only move it left, so the `stream_analytics` box
does not cover it.)

## What each task reads and writes

| Task | Reads | Writes |
|---|---|---|
| `ingest` | the data pack (a read-only mount) | `output/pipeline/handoff/bronze.pkl` |
| `validate` | `bronze.pkl` | `door.pkl`: what M2's Pydantic door accepted and rejected |
| `clean_integrate` | `door.pkl` | silver files, the canonical tables, `contracts.pkl` (M1's cleaning, M2's Pandera, M1's integration) |
| `warehouse_load` | the hand-off files | the warehouse in `postgres`, in one transaction, as `kestrel` |
| `create_topics` | | Kafka's raw, curated and rejected topics |
| `replay` | `stream_events.json` from the pack | the raw topic, up to its end-of-stream marker |
| `consume` | the raw topic | `stream_activity` and `fact_rejected_record` in `postgres` |
| `spark_analyses` | the Parquet files, on `spark` | `analytics_a01`–`a09` in `postgres` |
| `metrics` | the warehouse | `analytics_a10`, `analytics_metrics` (R1–R3 and the 11 metrics) |
| `dashboard_prep` | the warehouse | the `dash_*` tables, the column comments, "data as of" |
| `checks` | the warehouse, the previous run's snapshot | `output/checks/<run>.json`: run-twice, run against run, reconciliation |

## How to read it

The [warehouse inventory](warehouse_inventory.md) lists all 38 tables and materialized views, their inputs, row counts and the Airflow tasks that populate them.

| Part | What it is | Where |
|---|---|---|
| Boxes inside `airflow-scheduler` | the DAG `kestrel_pipeline`: eleven tasks, one chain, the stream and analytics stage as the task group `stream_analytics`. Each task calls one function of `kestrel_m3/pipeline/steps.py`, which calls M1/M2 code | [airflow/dags/kestrel_pipeline.py](../airflow/dags/kestrel_pipeline.py), [orchestration.md](orchestration.md) |
| `output/pipeline/` | how tasks hand data to each other: files (and tables), never XCom | [orchestration.md](orchestration.md) § 2 |
| `postgres` | the warehouse the DAG writes as `kestrel`, the only writer; the database `kestrel_synth` for Bonus 2 | [postgres/init.sql](../postgres/init.sql) |
| `ollama`, `pull-model` | Bonus 1's model server, only with `--profile agent`; `pull-model` downloads `qwen2.5:3b` once | [agent_eval.md](agent_eval.md) |
| Airflow's own services | the web UI (Trigger, the `FAIL_ONCE` variable), the one-time setup, and Airflow's metadata database | [orchestration.md](orchestration.md) |
| Bonus 1: analyst agent | Lab 10's agent loop: an MCP client of our server, the model on Ollama, the eval set | [agent_eval.md](agent_eval.md) |
| Bonus 2: synthetic day | learns from the warehouse (as `kestrel_reader`), writes a pack, which M2's own batch loads into the database `kestrel_synth`; then R1–R3 there | [synthetic.md](synthetic.md) |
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
