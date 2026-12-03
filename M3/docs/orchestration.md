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

**Evidence: run 3.** Run 3 ran the whole DAG again on the warehouse run 2 (section 5) had built.
Its `checks` task: M2's run-twice test passed, and against run 2 **0 of 38 tables changed** (22
warehouse tables, 11 analytics tables, 5 dashboard views):
[run3_checks.log](../evidence/orchestration/run3_checks.log),
[run3_rerun.json](../evidence/orchestration/run3_rerun.json). Its consumer read the second replay of
`stream_events.json` and skipped all 9,574 events in 4 seconds: the warehouse already held them.

## 5 · Retries and the fail-and-retry test

Every task retries twice, 30 s apart (O13). To show a retry, the Airflow Variable `FAIL_ONCE`
reaches `warehouse_load` with the try number: on try 1 it fails **after** all 22 tables are written
inside the transaction and **before** the commit, so PostgreSQL rolls everything back and the retry
has to build the warehouse again (O7).

**Evidence: run 2**, on a fresh stack (`docker compose down -v`, then `up`: an empty warehouse),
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
[run2_fail_once.json](../evidence/orchestration/run2_fail_once.json)): **all 22 warehouse tables
have the same row count and checksum**, and so do the 5 dashboard views. Table by table:
[notebook 01](../notebooks/01_orchestration.ipynb).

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
| `ingest` | 16 | 13 | 12 |
| `validate` | 38 | 32 | 32 |
| `clean_integrate` | 76 | 53 | 55 |
| `warehouse_load` | 152 | 125 (try 2) | 87 |
| `stream_analytics.create_topics` | 2 | 3 | 2 |
| `stream_analytics.replay` | 194 | 195 | 194 |
| `stream_analytics.consume` | 82 | 59 | 4 |
| `stream_analytics.spark_analyses` | 166 | 136 | 105 |
| `metrics` | 31 | 22 | 19 |
| `dashboard_prep` | 15 | 11 | 7 |
| `checks` | 456 | 391 | 401 |
| **whole run (minutes)** | **20.6** | **19.9** | **15.5** |

The slowest tasks are `checks` (about 6.5 minutes, most of it M2's run-twice test, which reruns the
contracts and loads the pack twice), the replay (9,577 messages at 50 a second) and Spark. Run 2
includes the failed first try of `warehouse_load` and the 30-second retry delay. Run 3's consumer
took 4 seconds: every event of the second replay was already in the warehouse.
