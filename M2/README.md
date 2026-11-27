# M2: contracts, warehouse, storage, Kafka and Spark

**Every decision and why:** [docs/decisions.md](docs/decisions.md).

| Task (brief) | Status | Start reading |
|---|---|---|
| 1 Contracts | done | [notebooks/01_contracts.ipynb](notebooks/01_contracts.ipynb), [docs/contracts.md](docs/contracts.md) |
| 2 Warehouse and storage | done | [notebooks/02_warehouse.ipynb](notebooks/02_warehouse.ipynb), [docs/warehouse.md](docs/warehouse.md) |
| 3 Beyond tables | done | [notebooks/03_beyond_tables.ipynb](notebooks/03_beyond_tables.ipynb), [docs/beyond_tables.md](docs/beyond_tables.md) |
| 4 Streaming | done | [notebooks/04_streaming.ipynb](notebooks/04_streaming.ipynb), [docs/streaming.md](docs/streaming.md) |
| 5 Spark analytics | done | [notebooks/05_analytics.ipynb](notebooks/05_analytics.ipynb), [docs/analytics.md](docs/analytics.md) |

Every table and column: [docs/data_dictionary.md](docs/data_dictionary.md).

## What the batch pipeline does

`python -m kestrel_m2.run_batch` reads **only the 9 raw batch files** in
`kestrel-telemetry-pack-v1/` and produces everything else:

| Step | What happens | Code |
|---|---|---|
| 1 read | 9 raw files → bronze frames (raw values + source file/line) | M1 `kestrel_clean.read.load_all()` |
| 2 door | Pydantic checks every record; unusable records → quarantine | M2 `contracts/records.py` |
| 3 clean | bronze → silver (= curated) tables | M1 `kestrel_clean.clean.clean_all()` |
| 4 check | Pandera checks every silver table; bad rows → quarantine, broken batch → halt | M2 `contracts/tables.py` |
| 5 combine | silver → canonical activity, one row per event | M1 `kestrel_clean.integrate.build_integration()` |
| 6 store | canonical activity → Parquet partitioned by day, for DuckDB and Spark | M2 `warehouse/storage.py` |
| 7 load | catalogue the raw files, flatten the policies in DuckDB, then the star schema in PostgreSQL, one transaction, upserts | M2 `warehouse/load.py`, `beyond_tables/` |

Current result on the pack: **1,156,592 canonical rows, 11,313 rejected records**, the same
as M1, and for every file received = accepted + rejected. A halted run exits with code 2.

## Run everything with Docker

From `M2/`, with Docker Desktop running (give it at least 6 GB of memory):

```bash
docker compose down -v          # optional: start from an empty database and empty Kafka topics
docker compose up --build -d    # build the images and start every container
docker compose ps -a            # the state and exit code of every container
docker compose logs pipeline    # what the batch pipeline did
docker compose logs consumer    # what the consumer decided: received = curated + rejected
```

No `.env` is needed; to change ports or credentials copy `.env.example` to `.env` first.

**Expected:** `postgres`, `kafka` and `spark` healthy, `adminer` running, and `kafka-init`,
`pipeline`, `producer`, `consumer`, `windows`, `analytics` exited with code 0.
`analytics` finishes last: it can keep running for a few minutes after every other one-shot
container has exited (Spark is computing the ten analyses and the eleven metrics), then it exits
with code 0. The `analytics_*` tables are complete once it has exited.

### What runs, in order

```
Block 0  build      the Python image (M1 + M2 code) and the Spark image (Spark 4.2.1 + Kafka connector + JDBC driver)
Block 1  services   postgres, kafka, spark start and become healthy; adminer starts once postgres is healthy
Block 2  parallel   pipeline (run_batch, steps 1-7: contracts, Parquet, warehouse)  |  kafka-init (creates the 3 topics)
Block 3             producer replays stream_events.json into the raw topic at 50 messages a second (about 3 minutes), then EOS
Block 4             consumer reads the raw topic to EOS: curated topic + stream_activity, rejected topic + fact_rejected_record
Block 5  parallel   windows (the bonus, Spark)  |  analytics (Task 5, Spark; finishes last)
```

The producer and the batch pipeline run at the same time. The consumer waits for the pipeline,
because it writes into the warehouse; if the producer is still replaying, the consumer keeps
reading until it sees EOS.

### The containers

| Container | Kind | What it does | Waits for |
|---|---|---|---|
| `postgres` | service | PostgreSQL 17: the warehouse (star schema, `stream_activity`, `analytics_*` tables) | nothing |
| `adminer` | service | a web page to browse the warehouse | `postgres` healthy |
| `kafka` | service | one Kafka broker in KRaft mode; topics are never created automatically | nothing |
| `spark` | service | the Spark Connect server (`local[2]`, 4 shuffle partitions, UTC); reads PostgreSQL over JDBC and Kafka directly | nothing |
| `kafka-init` | one-shot | creates the raw, curated and rejected topics, 3 partitions each, then exits | `kafka` healthy |
| `pipeline` | one-shot | `run_batch`: the 9 raw files → Pydantic → M1 cleaning → Pandera → partitioned Parquet → warehouse load; also builds the Python image the other one-shot containers use | `postgres` healthy |
| `producer` | one-shot | replays `stream_events.json` into the raw topic, keyed by `session_id`, ending with EOS | `kafka-init` finished |
| `consumer` | one-shot | validates each message, deduplicates on `event_id`, applies the 60 s watermark, writes accepted records to the curated topic and `stream_activity` and rejects (one reason each) to the rejected topic and `fact_rejected_record`, then commits the offsets | `kafka-init` and `pipeline` finished |
| `windows` | one-shot | the bonus: events and denied tool calls per tenant per one-minute window over the curated topic, in Spark → `output/stream/tenant_minute.csv` | `spark` healthy, `consumer` finished |
| `analytics` | one-shot | Task 5: the ten analyses, the skew measurement and plans, the eleven metrics → `analytics_*` tables | `spark` healthy, `pipeline` and `consumer` finished |

| Service | From your laptop | Inside Compose |
|---|---|---|
| PostgreSQL | `localhost:5434` | `postgres:5432` |
| Adminer | <http://localhost:8081> | `adminer:8080` |
| Kafka | `127.0.0.1:9092` | `kafka:19092` |
| Spark Connect | `sc://localhost:15002` | `sc://spark:15002` |
| Spark UI | <http://localhost:4040> | `spark:4040` |

**Adminer** (browse the warehouse): open <http://localhost:8081> and log in with

| Field | Value |
|---|---|
| System | PostgreSQL |
| Server | `postgres` (the Compose service name: Adminer runs inside Compose, so `localhost` would be Adminer itself) |
| Username / Password | `kestrel` / `kestrel` (local development credentials) |
| Database | `kestrel_m2` |

From a tool on your laptop instead (DBeaver, psql, VS Code), use host `localhost`, port `5434`.

Stop with `docker compose down`; add `-v` to also delete the database and Kafka volumes.

**After `schema.sql` changes** (a pull that adds or renames a table or column), recreate the
database once: `docker compose down -v`, then `docker compose up --build -d`. The load stops with
this instruction if it finds an old table.

## Run locally

One Python **3.12** environment, `M2/.venv`, for everything: the commands, the notebooks, and
M1's code (it holds M1's packages too). One Jupyter kernel, **Kestrel (Python 3.12)**, points at it.
`.venv/` is ignored by Git.

### Set up once

From `M2/`. Windows (cmd):

```bat
py -3.12 -m venv .venv
.venv\Scripts\activate.bat
python -m pip install -r requirements.txt -r ..\requirements.txt
python -m ipykernel install --user --name kestrel --display-name "Kestrel (Python 3.12)"
```

macOS / Linux: the same, with `python3.12 -m venv .venv` and `source .venv/bin/activate`.

- No Python 3.12? Windows: `winget install -e --id Python.Python.3.12`; macOS: `brew install python@3.12`.
- `--name kestrel` replaces any older kernel of that name, so M1's notebooks can use this kernel too.
  `jupyter kernelspec list` shows every kernel; remove one you no longer need with
  `jupyter kernelspec remove <name>` (for example `kestrel-m2`).

### Every time

Open a terminal in `M2/` and activate the environment (`(.venv)` appears in the prompt):

```bat
.venv\Scripts\activate.bat
```

Then run any of:

| Command | What it does | Needs |
|---|---|---|
| `python -m kestrel_m2.run_batch` | the whole batch pipeline, steps 1–7 | PostgreSQL (`docker compose up -d postgres`) |
| `python -m kestrel_m2.run_batch --no-db` | steps 1–6 only (contracts and files), no warehouse | nothing |
| `python -m kestrel_m2.run_batch --check-broken-input broken_inputs\renamed_column.parquet` | one deliberately broken file: exits with code 2 and says why | nothing |
| `python -m kestrel_m2.streaming.producer` | replay `stream_events.json` into Kafka at 50 messages a second, then EOS | Kafka (`docker compose up -d kafka kafka-init`) |
| `python -m kestrel_m2.streaming.consumer --group late-test --offset-reset latest` | the late-start test: a new group with `latest` after the producer finished reads nothing | Kafka |
| `python -m kestrel_m2.streaming.consumer` | read the stream to EOS: validate, dedup, reject with one reason, write the curated topic and table, then commit | Kafka, PostgreSQL after `run_batch` |
| `python -m kestrel_m2.streaming.windows` | the bonus: one-minute windows per tenant over the curated topic, in Spark | Spark (`docker compose up -d spark`), the consumer has run |
| `python -m kestrel_m2.analytics.run` | Task 5: the ten analyses, the skew measurement and plans, the eleven metrics, all written to `analytics_*` tables (about 3 minutes) | Spark and PostgreSQL after `run_batch` (and the consumer, for the stream rows of metric 9) |
| `python -m unittest discover -s tests` | the unit tests, under a minute (the streaming test replays the whole feed) | nothing |
| `python -m tests.test_idempotency` | the run-twice test, about 5 minutes, in a throwaway schema | PostgreSQL |

The other broken inputs are `malformed_timestamps.parquet` and `duplicate_batch.parquet`;
[broken_inputs/README.md](broken_inputs/README.md) lists what each one breaks.
The notebooks are in `notebooks/`: open one and pick the **Kestrel (Python 3.12)** kernel.

### All the deliverables, step by step

From `M2/`, in the order the tasks are read:

1. `docker compose down -v` (optional: an empty database and empty topics)
2. `docker compose up -d postgres adminer kafka kafka-init spark`
3. `.venv\Scripts\activate.bat` (macOS / Linux: `source .venv/bin/activate`)
4. `python -m kestrel_m2.run_batch`: steps 1–7, loads the warehouse
5. notebook **01**: the contracts and the broken-input runs (Task 1)
6. notebook **02**: the warehouse, the second load, the Parquet vs CSV benchmark and DuckDB (Task 2)
7. notebook **03**: the policies flattened in DuckDB and the source-file catalogue (Task 3)
8. notebook **04**: runs the producer and the consumer itself, the late-start test, the watermark and the windows (Task 4)
9. notebook **05**: the ten analyses, the plans and the eleven metrics in Spark, about 4 minutes (Task 5)
10. `python -m unittest discover -s tests`, then `python -m tests.test_idempotency` (the run-twice test, about 5 minutes)

Notebook 04 computes the one-minute windows but does not save them. If you need
`output/stream/tenant_minute.csv`, run `python -m kestrel_m2.streaming.windows` after notebook 04.

No `PYTHONPATH` is needed: `kestrel_m2` finds M1's `kestrel_clean` in the repository by itself.
Inside Docker the same commands run as
`docker compose run --rm --no-deps pipeline python -m kestrel_m2.run_batch --no-db`.

## Folder layout

One folder per task of the brief. **✓** = in its final form.

```
M2/
├─ README.md, docker-compose.yml, Dockerfile, spark/Dockerfile, requirements.txt, .env.example
├─ kestrel_m2/
│  ├─ config.py ✓          paths, database, Kafka topics, natural keys
│  ├─ run_batch.py ✓       the batch pipeline (steps 1-7 above)
│  ├─ contracts/ ✓    [1]  records.py (Pydantic) · tables.py (Pandera) · quarantine.py
│  ├─ warehouse/ ✓    [2]  schema.sql · dimensions.py · facts.py · aggregates.py · checks.py · load.py
│  │                        storage.py (Parquet files on disk, read by DuckDB and Spark)
│  ├─ beyond_tables/ ✓ [3] policies.py (sandbox_policies.json flattened in DuckDB) · catalog.py (source-file catalogue)
│  ├─ streaming/ ✓    [4]  producer.py · consumer.py · curate.py (the decision for one message) · windows.py (bonus, Spark)
│  └─ analytics/ ✓    [5]  run.py · dataframe_analyses.py (A1-A5) · sql_analyses.py (A6-A10, detection rules) · metrics.py · schema.sql
├─ notebooks/              01_contracts ✓ · 02_warehouse ✓ · 03_beyond_tables ✓ · 04_streaming ✓ · 05_analytics ✓
├─ tests/                  test_contracts ✓ · test_warehouse ✓ · test_storage ✓ · test_beyond_tables ✓ · test_streaming ✓ · test_analytics ✓ · test_idempotency ✓ (the run-twice test)
├─ broken_inputs/ ✓   [1]  the deliberately broken files
├─ docs/                   decisions.md ✓ · data_dictionary.md ✓ · contracts.md ✓ · warehouse.md ✓ · beyond_tables.md ✓ · streaming.md ✓ · analytics.md ✓
└─ output/                 generated (see below)
```

M2 imports M1's `kestrel_clean` and never changes it.

## What is in `M2/output/`

Everything here is generated: Git ignores the whole folder except the empty `.gitkeep` that keeps
it in the repository, and any file can be deleted at any time, because the next run writes it
again. A halted run writes only `quarantine/` and `contracts_report.json`. The `analytics_*` and
`stream_activity` results are tables in PostgreSQL, not files.

| File or folder | Written by | Read by | What it is |
|---|---|---|---|
| `silver/<table>.parquet` (14 files) | `run_batch`, steps 1–5 (`write_outputs`) | the consumer (reference tables), `analytics.run` (model prices), the notebooks | the curated tables after M1's cleaning and the Pandera checks: `activity`, `agents`, `tenants`, `tools`, `tool_aliases`, `model_pricing`, `policies` + its 4 list tables (`policy_tools`, `policy_egress`, `policy_ports`, `policy_fs`), `network_flows`, `sandbox_audit`, `siem_alerts` |
| `canonical_activity.parquet` | `run_batch`, step 5 (`write_for_spark`) | step 6, the benchmark, notebook 01, `test_warehouse` | one row per accepted event from every source (1,156,592 rows), in UTC microseconds, which Spark can read |
| `parquet/activity/event_date=<day>/data_0.parquet` (61 folders) | `run_batch`, step 6 (`storage.write_partitioned`) | DuckDB (notebook 02), Spark (A1, A5, metric 9) | the same rows plus `event_date` (the UTC day), one folder per day, rewritten on every run |
| `quarantine/<raw file>.csv` | `run_batch`, steps 1–5 (`quarantine.write_quarantine`) | people, notebook 01 | every rejected record of that raw file, one file per raw file that had rejects (5 on the pack): `source_file`, `source_line`, `record_id`, `reason` (one of 11), `raw_payload` |
| `quarantine/pandera_failure_cases.csv` | `run_batch`, step 4 | people | Pandera's own report: one row per failed check (empty when nothing failed) |
| `contracts_report.json` | `run_batch`, steps 1–5 (`write_report`) | people, notebook 01, `test_contracts` | `status` (passed or halted); per raw file received / accepted / rejected; rejects per reason |
| `catalog/source_catalog.parquet` | `run_batch`, step 7 (`beyond_tables.catalog`, saved by `load.py`) | notebook 03 | the source-file catalogue of the 11 raw files: path, format, size, row count, SHA-256, duplicate flag (the rows of `dim_source_file`) |
| `warehouse_report.json` | `run_batch`, step 7 (`load.py`) | people | row count and checksum of each of the 22 warehouse tables, the values the run-twice test compares |
| `warehouse_failures.csv` | `run_batch`, step 7, only on failure | people | Pandera's report when a warehouse table failed its check and the load was rolled back |
| `broken_inputs/<file>/` | `run_batch --check-broken-input` (notebook 01) | people | the report and quarantine of one broken-input run |
| `benchmark/` | notebook 02 (`storage.benchmark`) | notebook 02 (DuckDB) | the same rows five ways, for the CSV vs Parquet benchmark (about 350 MB): `activity.csv`, `activity.parquet`, `activity_sorted.parquet`, `by_event_date/`, `by_hour/` |
| `stream/tenant_minute.csv` | `python -m kestrel_m2.streaming.windows` | people | the Task 4 bonus: events and denied tool calls per tenant per one-minute window, from the curated topic (notebook 04 computes the same windows without saving them) |
| `analytics/skew.json` | `analytics.run` and notebook 05 (`run.skew`) | people (`analytics.md` quotes it) | where activity concentrates, A1's join types, its time before and after the skew response (best of 3), and the share of the fullest shuffle partition at 4 and at 200 partitions |
| `analytics/explain_a01_*.txt` (5 files) | `analytics.run` and notebook 05 (`run.skew`) | notebook 05 (prints them) | A1's physical plan: `default` (no hint), `before` and `after` the skew response, each of the last two in `explain('formatted')` form and as `…_simple.txt` in `explain()` form |
