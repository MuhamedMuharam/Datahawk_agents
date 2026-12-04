# Task 1 · Orchestration

The whole Kestrel pipeline, M1 and M2, as one Airflow DAG: `kestrel_pipeline`, in M3's Compose
stack. How to run it: [README](../README.md). Every decision and why:
[decisions.md](decisions.md) (S, O).

## 1 · The DAG

```
ingest > validate > clean_integrate > warehouse_load
  > stream_analytics [create_topics > replay > consume > spark_analyses]
  > metrics > dashboard_prep > checks
```

Eleven tasks in one chain: the brief's eight stages, with stream and analytics as the task group
`stream_analytics` (its tasks show in the Graph view as `stream_analytics.<task>`). One chain on
purpose: the consumer writes into the warehouse, so it waits for the load, and Spark reads both.
The DAG runs when triggered (`schedule=None`), one run at a time (`max_active_runs=1`).

![Graph view of run 1, the group stream_analytics expanded](../evidence/orchestration/graph_view.png)

**How a task runs.** Every task is an `ExternalPythonOperator` that calls one function of
[kestrel_m3/pipeline/steps.py](../kestrel_m3/pipeline/steps.py) in the Kestrel environment, `/opt/kestrel/venv`,
which holds exactly M1's and M2's pinned packages. It is a PythonOperator whose function runs in
another Python: Airflow 2.10 needs SQLAlchemy < 2.0 and M2 is built on 2.0 (decision S4). The
function imports M1/M2 and calls their existing functions; nothing is copied.

## 2 · What each task calls, reads and writes

| Task | Calls | Reads → writes | Why a rerun changes nothing |
|---|---|---|---|
| `ingest` | M1 `read.load_all()` | the 9 raw batch files → `handoff/bronze.pkl` | the file is replaced |
| `validate` | M2 `check_raw_records()`: the Pydantic door | bronze → `handoff/door.pkl` | same input, same output, replaced |
| `clean_integrate` | M1 `clean_all()`, M2 `check_silver_tables()` (Pandera), M1 `reconcile()`, M2 `halt_if_too_many()`, M1 `build_integration()` + `canonical_checks()`, M2 `write_outputs()` | door → M2's `silver/`, `canonical_activity.parquet`, `parquet/activity/`, `quarantine/`, `contracts_report.json`; `handoff/contracts.pkl` | M2 rewrites every file |
| `warehouse_load` | M2 `load_warehouse()` in one transaction, `publish_report()` | silver + contracts + canonical → the 22 tables | upserts on natural keys; aggregates delete-then-insert (M2's run-twice test) |
| `stream_analytics.create_topics` | Kafka `AdminClient.create_topics()` | → raw, curated, rejected topics, 3 partitions | an existing topic is kept |
| `stream_analytics.replay` | M2 `producer.replay()` | `stream_events.json` → raw topic, then EOS; `ops.stream_replay` | adds messages to Kafka, never to the warehouse |
| `stream_analytics.consume` | M2 `consumer.run()` | raw topic to EOS → curated and rejected topics, `stream_activity`, `fact_rejected_record`; `ops.stream_replay` | events the warehouse already holds are skipped; writes keyed on `event_id` |
| `stream_analytics.spark_analyses` | M2 `analytics.run`: views, A1–A9, skew, window check, `persist_all()` | warehouse (JDBC) + Parquet → `analytics_a01`–`a09`, `analytics/` | each table emptied and rewritten in one transaction |
| `metrics` | M2 detection rules, `score_with_labels()` (A10), `metrics.compute()` | warehouse + Parquet + labels → `analytics_a10`, `analytics_metrics` | same |
| `dashboard_prep` | [dashboard_prep.py](../kestrel_m3/pipeline/dashboard_prep.py) | warehouse → `dash_*` views, `ops.pipeline_run.data_as_of` | `REFRESH MATERIALIZED VIEW`: the same rows |
| `checks` | [checks.py](../kestrel_m3/pipeline/checks.py): M2's run-twice test, run against run, reconciliation | warehouse → `output/checks/<run>.json`, `ops.pipeline_run` | reads only |

`ingest`, `validate` and `clean_integrate` together are M2's `run_contracts()`: the same calls in
the same order, cut where its steps meet (O2).

## 3 · Files and tables, never XCom

Every task reads its inputs from `output/pipeline/` (mounted at the same path in Airflow and in
Spark) or from PostgreSQL, and writes its results there. No task returns a value and
`do_xcom_push` is off for all of them (O4).

| File | Written by | Read by |
|---|---|---|
| `handoff/bronze.pkl` | `ingest` | `validate`, `clean_integrate` |
| `handoff/door.pkl` | `validate` | `clean_integrate` |
| `silver/*.parquet`, `canonical_activity.parquet`, `parquet/activity/` | `clean_integrate` (M2's `write_outputs()`) | `warehouse_load`, `consume`, Spark |
| `handoff/contracts.pkl` | `clean_integrate` | `warehouse_load` |

Bronze and the door's frames are pickles because the raw values have mixed types that Parquet
would coerce; every file is written under a temporary name and renamed, so a failed attempt never
leaves half a file (O3). Loading the warehouse from these files gives the same tables, row for row,
as M2's own in-memory run.

Run metadata lives in its own schema `ops`, one row per DAG run: `ops.pipeline_run` (data as of,
status, snapshot, check report) and `ops.stream_replay` (what each replay sent and the consumer
decided). It records runs; it is not warehouse data, so the checks leave it out (O11).

## 4 · Running the DAG twice changes nothing

The last task, `checks`, proves it on every run and fails on any difference (O9):

1. **M2's run-twice test**, called unchanged: the pack loaded twice into a throwaway schema inside
   one rolled-back transaction; all 22 tables keep their row count and checksum.
2. **This run against the previous one:** M2's `snapshots()` (row count + md5 of every row, in key
   order) for the 22 warehouse tables, plus `analytics_*` (count + md5 with floats rounded to 6
   decimals; Spark's approximate p50/p95 values compared one by one, within 0.1%) and `dash_*`
   (count), compared with the last checked run.
3. **Reconciliation:** per raw file, the records the warehouse received equal the file's records;
   for `stream_events.json`, curated + rejected equal its events.

**Why three checks, and how 2 and 3 differ.** Each answers a different question, and each can pass
where another would fail:

| Check | Question | Compares | Catches | Cannot catch |
|---|---|---|---|---|
| 1 · run-twice (M2) | Does *loading* twice change the warehouse? | two loads of the pack, inside one transaction that is rolled back | a load that duplicates rows or drifts on a second pass | anything outside the load: Kafka, Spark, the views; anything across real runs |
| 2 · run against run | Did *this DAG run* change anything the previous run built? | this run's 38 tables with the snapshot the last checked run left in `ops.pipeline_run` | a rerun that adds, drops or alters a row anywhere: warehouse, stream, Spark results, dashboard views | data that is wrong the same way in both runs (both could lose the same records) |
| 3 · reconciliation | Did *every record* of the pack arrive, exactly once? | for each raw file, the records it holds with what the warehouse holds for it (accepted + rejected); for the stream, curated + rejected with the file's events | a record lost or counted twice, in this run alone | a value that changes between runs while the counts stay right |

So check 2 is about **time** (the same input gives the same tables, run after run) and check 3 is
about **completeness** (inside one run, nothing is lost or duplicated). On a run with no previous
checked run, check 2 records this run's snapshot as the baseline; checks 1 and 3 still run.

**Evidence: run 3.** Run 3 ran the whole DAG again on the warehouse run 2 (section 5) had built.
Its `checks` task: M2's run-twice test passed, and against run 2 **0 of 38 tables changed** (22
warehouse tables, 11 analytics tables, 5 dashboard views):
[run3_checks.log](../evidence/orchestration/run3_checks.log),
[run3_rerun.json](../evidence/orchestration/run3_rerun.json). In Airflow's Grid, runs 2 and 3 side by side,
every task green ([graph_view_run3.png](../evidence/orchestration/graph_view_run3.png)). Its consumer read the second replay of
`stream_events.json` and skipped all 9,574 events in 5 seconds: the warehouse already held them.

## 5 · Retries and the fail-and-retry test

Every task retries twice, 30 s apart (O13). To show a retry, the Airflow Variable `FAIL_ONCE`
reaches `warehouse_load` with the try number: on try 1 it fails **after** all 22 tables are written
inside the transaction and **before** the commit, so PostgreSQL rolls everything back and the retry
has to build the warehouse again (O7).

**Evidence: run 2** (`run_2_fail_once`), on a fresh stack (`docker compose down -v`, then `up`: an empty warehouse),
with `FAIL_ONCE=true` ([attempt 1](../evidence/orchestration/run2_warehouse_load_attempt1.log),
[attempt 2](../evidence/orchestration/run2_warehouse_load_attempt2.log)):

```
attempt 1  warehouse_load: 22 tables, 1,073,631 rows written in the transaction (fact_session 100,000)
           after the rollback: fact_session holds 0 committed rows (the table itself was rolled back)
           SimulatedFailure: FAIL_ONCE is true and this is try 1: failing before the commit, so the whole load is rolled back
           Marking task as UP_FOR_RETRY
attempt 2  warehouse_load: 22 tables, 1,073,631 rows written in the transaction (fact_session 100,000)
           warehouse_load: committed. Checksums of all 22 tables in warehouse_report.json
           Marking task as SUCCESS
```

The rest of the run went green and its `checks` passed. Against run 1, the clean run built on
another empty stack ([run1_clean.json](../evidence/orchestration/run1_clean.json),
[run2_fail_once.json](../evidence/orchestration/run2_fail_once.json)): **all 38 tables are equal**:
the 22 warehouse tables have the same row count and checksum, and so do the 11 analytics tables
and the 5 dashboard views. Table by table: [notebook 01](../notebooks/01_orchestration.ipynb).

## 6 · Dashboard prep

`dashboard_prep` creates the dashboard's materialized views if missing, refreshes them, runs
`ANALYZE`, and as its last step writes this run's `data_as_of` to `ops.pipeline_run`: every
dashboard page shows it.

| View | One row per |
|---|---|
| `dash_session` | session: tenant, agent, version, outcome, duration, tokens, cost, tools, goal drift, violations, detection rules R1–R3 |
| `dash_violation` | tool-policy violation, egress violation or sandbox DENY |
| `dash_quality_daily` | day × source file × event type: received, rejected, late |
| `dash_reject` | day × source file × event type × reason (with tenant and agent) |
| `dash_stream` | day × event type × outcome of `stream_events.json` |

M2's detection rules (Spark SQL) are written in PostgreSQL in `dash_session`; they flag the same
1,679 sessions as M2, and its goal-drift rate is M2's metric 5, 0.0876 (O12).

## 7 · Timings

Measured on a Windows laptop with Docker Desktop, from Airflow's task instances
([runs.json](../evidence/orchestration/runs.json)):

| Task | run 1 · clean (s) | run 2 · fail once (s) | run 3 · rerun (s) |
|---|---|---|---|
| `ingest` | 16 | 13 | 15 |
| `validate` | 38 | 35 | 42 |
| `clean_integrate` | 65 | 55 | 67 |
| `warehouse_load` | 166 | 141 (try 2) | 126 |
| `stream_analytics.create_topics` | 4 | 2 | 3 |
| `stream_analytics.replay` | 195 | 195 | 196 |
| `stream_analytics.consume` | 55 | 65 | 5 |
| `stream_analytics.spark_analyses` | 129 | 152 | 154 |
| `metrics` | 26 | 23 | 27 |
| `dashboard_prep` | 13 | 14 | 9 |
| `checks` | 403 | 460 | 485 |
| **whole run, start to end (minutes)** | **18.7** | **22.2** | **19.0** |

The slowest tasks are `checks` (7 to 8 minutes, most of it M2's run-twice test, which reruns the
contracts and loads the pack twice), the replay (9,577 messages at 50 a second) and Spark. Run 2
includes the failed first try of `warehouse_load` (about 2.5 minutes) and the 30-second retry delay.
Run 3's consumer took 5 seconds: every event of the second replay was already in the warehouse.

## 8 · Every file of Task 1, and what it reuses

M3 adds **no** data-processing code of its own: every task calls the M1 and M2 functions that
already exist. What M3 adds is the wiring around them: the stack, the DAG, a thin step per task,
the checks, and the views the dashboard reads.

**The stack**

| File | What it does |
|---|---|
| [docker-compose.yml](../docker-compose.yml) | The whole stack: the warehouse PostgreSQL (`postgres`, port 5435), Airflow's own PostgreSQL (`airflow-postgres`), Adminer, Kafka, M2's Spark Connect server, Airflow (`airflow-init`, `airflow-scheduler`, `airflow-webserver`) and the dashboard. It mounts `M1/`, `M2/` and `M3/` read-only into Airflow at `/opt/kestrel/{M1,M2,M3}`, the data pack at `/data/raw`, and `M3/output/` read-write, so Airflow and Spark see the hand-off folder at the same path |
| [.env.example](../.env.example) | Ports and passwords you may change; the stack works without a `.env` |
| [postgres/init.sql](../postgres/init.sql) | Runs once, on the first start of an empty `postgres` volume: creates the database `kestrel_synth` (bonus 2) and the read-only role `kestrel_reader` (the dashboard and the MCP server use it) |
| [airflow/Dockerfile](../airflow/Dockerfile) | The Airflow image: `apache/airflow:2.10.3-python3.12` plus a second Python environment, `/opt/kestrel/venv`, with exactly M2's pinned packages (M2's `requirements.txt`, which includes M1's). Airflow runs in its own Python; our tasks run in this one |
| [airflow/Dockerfile.dockerignore](../airflow/Dockerfile.dockerignore) | Sends only the two `requirements.txt` files to the image build, not the whole repository |
| `airflow/logs/` | Airflow writes every task attempt's log here: `dag_id=…/run_id=…/task_id=…/attempt=N.log` (ignored by Git) |

**The DAG and the code it calls**

| File | What it does | Reuses |
|---|---|---|
| [airflow/dags/kestrel_pipeline.py](../airflow/dags/kestrel_pipeline.py) | The DAG: 11 tasks in one chain (8 stages, `stream_analytics` as a task group), retries, `FAIL_ONCE`, one run at a time. Each task is an `ExternalPythonOperator` calling `run_step(step, arguments)` in `/opt/kestrel/venv` | – |
| [kestrel_m3/\_\_init\_\_.py](../kestrel_m3/__init__.py) | Puts `M2/` on the import path, so `import kestrel_m2` (and through it M1's `kestrel_clean`) works from `M3/` with no setup | M1, M2 packages |
| [kestrel_m3/config.py](../kestrel_m3/config.py) | M3's settings: sets M3's defaults (port 5435, Kafka 9093, Spark 15003, output folder) **before** M2's config reads the environment, then adds M3's own paths (`handoff/`, `checks/`, `sql/`) and tolerances | M2's `config` |
| [kestrel_m3/pipeline/steps.py](../kestrel_m3/pipeline/steps.py) | One short function per task (`ingest`, `validate`, … `checks`). Each loads its inputs (hand-off file, Parquet or the warehouse), calls the M1/M2 functions, and saves its result for the next task. Also `save()`/`load()` for the hand-off files and a command line: `python -m kestrel_m3.pipeline.steps <task>` | M1 `read`, `clean`, `integrate`; M2 `check_raw_records`, `check_silver_tables`, `halt_if_too_many`, `write_outputs`, `load_warehouse`, `producer.replay`, `consumer.run`, `analytics`, `detection`, `metrics` |
| [kestrel_m3/pipeline/checks.py](../kestrel_m3/pipeline/checks.py) | The `checks` task: (1) M2's run-twice test, imported from `M2/tests/test_idempotency.py`; (2) a snapshot of all 38 tables (row count and checksum) compared with the previous checked run's, from `ops.pipeline_run`; (3) the reconciliation per file. Writes `output/checks/<run>.json` and fails the task if any check fails. Also `python -m kestrel_m3.pipeline.checks compare a.json b.json` | M2's `run_twice()`, M2's `snapshots()` |
| [kestrel_m3/pipeline/dashboard_prep.py](../kestrel_m3/pipeline/dashboard_prep.py) | The `dashboard_prep` task: runs `dashboard.sql`, refreshes the five views, `ANALYZE`, then writes "data as of" | – |
| [kestrel_m3/pipeline/sql/ops.sql](../kestrel_m3/pipeline/sql/ops.sql) | The `ops` schema: `ops.pipeline_run` (one row per DAG run: data as of, status, snapshot, check report) and `ops.stream_replay` (what each replay sent and the consumer decided). Run metadata, not warehouse data | – |
| [kestrel_m3/pipeline/sql/dashboard.sql](../kestrel_m3/pipeline/sql/dashboard.sql) | The five `dash_*` materialized views the dashboard reads, with M2's detection rules R1–R3 written in PostgreSQL | M2's rules (`detection.py`) |

**Tests and evidence**

| File | What it does |
|---|---|
| [tests/test_dag.py](../tests/test_dag.py) | Loads the DAG as Airflow does (`DagBag`) and checks its shape: the 11 task ids in order, the chain, the group, the operator and its Python, retries, no XCom, one run at a time, no schedule. Run in the scheduler: `docker compose exec airflow-scheduler python /opt/kestrel/M3/tests/test_dag.py` |
| [tests/test_pipeline.py](../tests/test_pipeline.py) | Without the stack: the hand-off files round-trip, and the snapshot comparison finds a changed table, ignores float noise and compares percentiles within their tolerance. `python -m tests.test_pipeline` |
| [notebooks/01_orchestration.ipynb](../notebooks/01_orchestration.ipynb) | Reads the evidence of the three runs: the Graph view, every task's state and time, the failed and retried load, run against run |
| [evidence/orchestration/](../evidence/orchestration/README.md) | The three runs: screenshots, the task instances from Airflow's API, the `warehouse_load` logs of run 2, the checks' reports |

**What a run leaves in `output/`** (ignored by Git, rebuilt by every run)

| Folder | Holds |
|---|---|
| `output/pipeline/handoff/` | `bronze.pkl` (the 9 raw files as M1 reads them), `door.pkl` (records admitted and rejected by M2's Pydantic door), `contracts.pkl` (all rejects, the reconciliation per file, Pandera's failure cases): what one task hands to the next |
| `output/pipeline/` (the rest) | M2's own outputs: `silver/`, `canonical_activity.parquet`, `parquet/activity/`, `quarantine/`, `contracts_report.json`, `warehouse_report.json`, `catalog/`, Spark's `analytics/` |
| `output/checks/` | One report per checked run: `<run_id>.json` |
