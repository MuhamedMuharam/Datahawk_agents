# M2: Contracts, warehouse, storage, Kafka and Spark

Phases 0–2 are implemented: the shared stack, Lab 4 contracts and Lab 5 warehouse. Start with
[notebooks/01_contracts_demo.ipynb](notebooks/01_contracts_demo.ipynb) for the
record door, real-data run, quarantine and deliberately halted batches.
[docs/contracts.md](docs/contracts.md) explains the rules and measured results;
[docs/data_dictionary.md](docs/data_dictionary.md) records the M2 policies.
Continue with [notebooks/02_warehouse.ipynb](notebooks/02_warehouse.ipynb) for modeling, policy time travel and replay checks.
[docs/model.md](docs/model.md) describes the 21 warehouse tables; verification is in
[docs/phase2_checks.md](docs/phase2_checks.md).

## Run the stack and warehouse

From `M2/`, with Docker Desktop running:

```bash
docker compose up --build -d
docker compose ps -a
docker compose logs pipeline producer consumer analytics
```

No `.env` is required. To customize, copy `.env.example` to `.env` before starting.
The first build downloads Kafka, Spark, Python dependencies and connector JARs.
Allow Docker at least 6 GB of memory for this development stack.

Expected result: `postgres`, `kafka` and `spark` are healthy; `adminer` is running;
`kafka-init`, `pipeline`, `producer`, `consumer` and `analytics` exit with code 0.
These one-shot setup jobs must exit; they are not long-running workers yet.

The pipeline validates raw records with Pydantic, calls M1's cleaners with Pandera
gates between zones, verifies canonical integration, writes validated output,
and then validates and loads all 21 warehouse tables in one PostgreSQL transaction.
It always validates the raw pack; an existing
canonical file cannot bypass the contracts. Current results: **1,154,989 canonical
rows and 12,916 rejected records**, with every source reconciled.

M1 code, notebooks and outputs are left untouched. Silver frames are written to
`M2/output/silver/`; the Spark-compatible canonical copy is
`M2/output/m1/canonical_activity.parquet`. Silver retains UTC nanoseconds; the
Spark copy uses lossless UTC microseconds, failing if precision would be lost.
Spark reads the validated copy and reports its row count. Producer and consumer currently check Kafka topics;
they do not replay or consume the hold-out feed until Phase 5.

| Service | Laptop address | Inside Compose |
|---|---|---|
| PostgreSQL | `localhost:5434` | `postgres:5432` |
| Adminer | <http://localhost:8081> | `adminer:8080` |
| Kafka | `localhost:9092` | `kafka:19092` |
| Spark Connect | `sc://localhost:15002` | `sc://spark:15002` |
| Spark UI | <http://localhost:4040> | `spark:4040` |

Adminer: system PostgreSQL, server `postgres`, user/password `kestrel`,
database `kestrel_m2`. These are local development credentials. Published ports
bind to localhost. M2 uses its own Compose project and database volume, with
different PostgreSQL/Adminer ports from M1.

Stop with `docker compose down`; the warehouse and Kafka logs remain in named
volumes. `docker compose down -v` also deletes those M2 volumes and their data.
DDL runs on each pipeline startup, not only on first database initialization.
`CREATE TABLE IF NOT EXISTS` preserves rows; later schema changes need explicit
migrations. M2 uses COPY staging and natural-key upserts, preserving stable agent/source keys.
Aggregate date partitions are replaced atomically. M2 does not call M1's
`if_exists="replace"` loader.

## Layout and ownership

| Path | Purpose | Plan owner |
|---|---|---|
| `docker-compose.yml`, `Dockerfile`, `.env.example`, `requirements.txt` | Shared setup; Python image builds from repository root to import M1 | All / T2 merges |
| `spark/Dockerfile` | Spark 4.0.2 Connect, Kafka connector and PostgreSQL JDBC | T3 |
| `kestrel_m2/config.py` | Paths, topics, natural keys and shared constants | All |
| `kestrel_m2/contracts/` | Pydantic record door, Pandera schemas, one-reason quarantine and batch gates | T1 |
| `kestrel_m2/streaming/` | Topic check now; producer, consumer, state and windows in Phase 5 | T1 |
| `kestrel_m2/warehouse/` | Additive DDL, dimensions, facts, COPY/upserts and SQL aggregates | T2 |
| `kestrel_m2/catalog/` | Source metadata catalogue implemented; DuckDB flattening in Phase 3 | T2 |
| `kestrel_m2/storage/` | Partitioned Parquet and benchmarks in Phase 4 | T3 |
| `kestrel_m2/analytics/sql/` | Spark analyses and metrics in Phase 6 | T3 |
| `tests/`, `fixtures/broken/`, `notebooks/` | Checks and later demonstrations | Per track |
| `output/` | Generated Parquet, quarantine and catalogue, ignored by Git | Per track |
| `docs/` | Shared interfaces, contracts and updated data dictionary | All |

Empty planned folders contain `.gitkeep` so they survive a clone. Tests under
M2 are explicitly exempted from the repository's existing `tests` ignore rule.

## Shared interfaces

See [docs/interfaces.md](docs/interfaces.md) for rejection priority, table grains,
Parquet columns/partitioning, configuration and Kafka semantics. Import
`kestrel_clean` from M1 instead of copying its normalization or policy logic.
Track branches from the plan are `m2-contracts-stream`, `m2-warehouse`, and
`m2-spark`; review each checkpoint with someone from another track. Branches and
PRs are created when those tracks begin, not by the setup services.

## Local development and checks

From the repository root, use a separate Python 3.12 environment for M2:

```bash
python3.12 -m venv M2/.venv
M2/.venv/bin/python -m pip install -r M2/requirements.txt
PYTHONPATH=M1:M2 M2/.venv/bin/python -m unittest discover -s M2/tests -v
docker compose -f M2/docker-compose.yml config --quiet
M2/.venv/bin/python -m unittest discover -s M2/tests -p check_compose.py -v
```

The root `pyproject.toml` and existing M1 environment are unchanged. Inside the
Python image, `PYTHONPATH` already includes M1 and M2. To run the same unit tests:

```bash
docker compose run --rm --no-deps pipeline python -m unittest discover -s /app/M2/tests -v
```

To run contracts locally without PostgreSQL, from the repository root:

```bash
PYTHONPATH=M1:M2 M2/.venv/bin/python -m kestrel_m2.run_batch --no-db
```

To run the notebook, install the existing notebook tools into that same environment
with `M2/.venv/bin/python -m pip install -r requirements.txt`, then select its
Python interpreter as the notebook kernel. The notebook finds M1 and M2 itself
and executes every demonstration through the reusable modules.

A deliberately broken input, from `M2/` after the image is built:

```bash
docker compose run --rm --no-deps pipeline python -m kestrel_m2.run_batch --no-db --check-fixture fixtures/broken/renamed_column.parquet
```

This deliberately exits 2. The other fixtures are `malformed_timestamps.parquet`
and `duplicate_batch.parquet`. Reports/quarantine are isolated under
`output/contract_demos/<fixture>/`; no accepted output or database data is written.
The automated tests check these process exit codes and the absence of output.

Normal runs write `output/contracts_report.json`, `reconciliation.csv`,
`contract_failures.csv`, `rejected_records.parquet`, validated `silver/` frames,
and per-source JSONL under `output/quarantine/`. Quarantine is replaced on replay,
not appended. A halted run keeps its diagnostic/quarantine evidence and blocks
dependent Compose jobs; older successful artifacts are not deleted.

The stricter tool finish-time rule quarantines 1,603 rows M1 previously kept and
flagged. Carry this documented population change into later metric comparisons.
Phase 2 writes `output/warehouse_report.json` (table counts and ordered full-row
checksums) and `output/catalog/source_catalog.parquet`. Failed warehouse contracts
write `warehouse_failures.csv` and `warehouse_quarantine/` and roll back database
writes. Kafka processing and Spark analyses remain later phases.

For the PostgreSQL integration check, start PostgreSQL first, then run:

```bash
docker compose up -d postgres
docker compose run --rm pipeline python -m unittest discover -s /app/M2/tests -p check_database.py -v
```

The integration check applies DDL twice, checks every natural key and the rejection
enum, and verifies that existing rows survive. Run the full Phase 2 integration
script explicitly (ordinary unit discovery remains DB-free):

```bash
# From the repository root, with PostgreSQL running:
PYTHONPATH=M1:M2 M2/.venv/bin/python M2/tests/test_idempotency.py
# Or from M2/, using the built image:
docker compose run --rm --no-deps pipeline python /app/M2/tests/test_idempotency.py
```

This validates the raw pack, runs the entire warehouse load twice, checks all 21
counts/checksums and pandas/source reconciliations, tests stable keys and rollback,
and rolls back its disposable schema. To populate the normal warehouse locally:

```bash
PYTHONPATH=M1:M2 M2/.venv/bin/python -m kestrel_m2.run_batch
```

The catalogue includes metadata for the hold-out stream and labels without using
them in facts or scoring. Phase 2 replay assumes the same immutable telemetry pack;
use a separate database for a different pack. DuckDB flattening is Phase 3.

Historical Phase 0 checks are in [docs/phase0_checks.md](docs/phase0_checks.md);
their pre-contract row counts are superseded by the Phase 1 results above.

## Implementation references

- [Apache Kafka single-node KRaft example](https://github.com/apache/kafka/blob/trunk/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml): two advertised client listeners and single-broker replication settings.
- [Spark Connect 4.0.2](https://spark.apache.org/docs/4.0.2/spark-connect-overview.html): Connect server and matching Python client.
- [PyArrow Parquet timestamp encoding](https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html): explicit microsecond conversion with truncation forbidden.
