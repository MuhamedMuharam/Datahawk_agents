# M1: Sources, containers, cleaning

Kestrel Milestone 1 (due Monday 19 October 2026, 23:59). We turn nine files in four formats and three clocks into one canonical activity table plus a rejects table, and document every decision on the way.

```
kestrel-telemetry-pack-v1/  ──►  read.py  ──►  clean.py  ──►  integrate.py  ──►  metrics.py
9 files, 4 formats               bronze        silver +       canonical          4 M1 metrics
                                 frames        rejects        activity table
                                 (phase 1)     (phase 3)      (phase 4)          (phase 5)
```

| Phase | What | Status |
|---|---|---|
| 0 | Compose stack, Dockerfile, env | done |
| 1 | Read every file in its own format (`read.py`) | done |
| 2 | Profile: what is wrong, before fixing (`notebooks/01_profile.ipynb`) | done |
| 3 | Clean: UTC, dedup, entity resolution, repairs, rejects (`clean.py`) | done |
| 4 | Canonical table, policy join, SIEM correlation (`integrate.py`) | done |
| 5 | Metrics 1, 2, 8, 9 (`metrics.py`) | done |
| 6 | Data dictionary, data-quality findings, clean-clone test (`docs/`) | done |

## Where to start reading

1. **`notebooks/01_profile.ipynb`**: every problem in the data, found and counted before anything is fixed. Ends with a findings table.
2. **`notebooks/02_pipeline_walkthrough.ipynb`**: the pipeline step by step. Each section calls one function of the module and shows before/after counts. This is the notebook to open to understand everything.
3. **`docs/decisions.md`**: every problem, how it was detected, its count, and the cleaning decision taken (with the function that implements it).
4. **`kestrel_clean/`**: the logic itself. Both notebooks and `docker compose up` call the same functions.

## Layout

```
M1/
  docker-compose.yml        postgres + adminer + pipeline (runs kestrel_clean.run once)
  Dockerfile                pinned python:3.12 image for the pipeline
  .env.example              template for .env: ports, credentials, data and output folders
  requirements.txt          pipeline dependencies, pinned
  kestrel_clean/
    config.py               paths (from env vars), constants, closed enums
    read.py                 phase 1-2: loaders, Parquet schema check, syslog regex, profile()
    clean.py                phase 3: reference data, timestamps -> UTC, dedup, entity
                            resolution, repairs + quality flags, rejection engine
    integrate.py            phase 4: canonical activity table, policy join, egress check,
                            SIEM <-> network_flows correlation, canonical checks
    metrics.py              phase 5: metrics 1, 2, 8, 9 and the metrics.md report
    run.py                  end to end: read -> clean -> integrate -> metrics -> write output/
                            -> load Postgres
  notebooks/
    01_profile.ipynb
    02_pipeline_walkthrough.ipynb
  output/                   written by the pipeline (silver/ is git-ignored)
  docs/                     decisions.md (data-quality findings), data_dictionary.md, metrics.md
```

## The data

The raw pack is committed in the **repository root**, so after cloning this path already exists and there is nothing to unzip:

```
Datahawk_agents/kestrel-telemetry-pack-v1/agent_activity.parquet
```

Both Docker and local runs read it from there by default. (To point at a copy elsewhere, set `KESTREL_DATA_HOST_DIR` in `M1/.env` for Docker, or `KESTREL_DATA_DIR` for local runs.)

## Settings: `M1/.env`

All settings (Postgres credentials and port, Adminer port, where the data pack is, where outputs go) live in one file, `M1/.env`. Docker Compose reads it for `docker-compose.yml`, and `kestrel_clean/config.py` reads the same file for local runs and the notebooks, so the two always agree.

`.env` is git-ignored; `.env.example` is the committed template with the same keys. Every value has a built-in default, so a clean clone works without any `.env`. To customise:

```bash
cp .env.example .env
```

## Run it with Docker (what the markers do)

From `M1/`:

```bash
docker compose up --build
```

This builds the pipeline image, starts PostgreSQL and Adminer, and runs the pipeline once (about a minute). The pipeline writes `output/` and `docs/metrics.md`, loads every silver table plus `canonical_activity` and `fact_rejected_record` into Postgres, then exits; Postgres and Adminer keep running. Stop with `Ctrl+C`, and `docker compose down -v` to start again from an empty database.

| Service | Where | Login |
|---|---|---|
| Adminer | <http://localhost:8080> | System PostgreSQL, server `postgres`, user `kestrel`, password `kestrel`, database `kestrel` |
| PostgreSQL | `localhost:5433` | same credentials |

Ports can be changed in `.env`.

## Run it locally (for development and the notebooks)

From the repository root, once:

```bash
uv venv --python 3.12 .venv
uv pip install --python .venv -r requirements.txt
```

(or `python3.12 -m venv .venv`, activate it, then `pip install -r requirements.txt`). The root `requirements.txt` pulls in `M1/requirements.txt` plus the notebook packages.

**Notebook kernel:** register the venv once as a Jupyter kernel called `kestrel`:

```bash
.venv/Scripts/python -m ipykernel install --user --name kestrel --display-name "kestrel (Python 3.12.14)"
```

(`.venv/bin/python` on macOS/Linux.) Then in VS Code: *Select Kernel → Select Another Kernel → Jupyter Kernel → kestrel (Python 3.12.14)*. The notebooks already ask for the `kestrel` kernel, so Jupyter picks it automatically. The notebooks find `kestrel_clean` on their own, whether they run from `M1/notebooks/`, `M1/` or the repository root.

Run the pipeline without Docker, from `M1/`:

```bash
python -m kestrel_clean.run --no-db
```

Drop `--no-db` to also load Postgres (start it first with `docker compose up -d postgres adminer`).

## What the pipeline produces

| Output | Content |
|---|---|
| `output/canonical_activity.parquet` | the canonical activity table: accepted activity, network flows, sandbox audit and SIEM alerts in one schema (columns in `docs/data_dictionary.md`) |
| `output/silver/*.parquet` | cleaned tables: activity, network_flows, sandbox_audit, siem_alerts, tenants, agents (Type-2 with `agent_sk`), tools, tool_aliases, model_pricing, policies + child tables |
| `output/rejected_records.parquet` | every rejected record: `source_file`, `source_line`, `record_id`, one `reason` from the closed enum, `raw_payload` |
| `output/siem_correlation.parquet` | one correlation summary per alert, including chosen flow/session and candidate IDs |
| `output/siem_correlation_candidates.parquet` | every candidate alert-flow pair, times, session and selected flag |
| `output/audit_policy_evidence.parquet` | logged versus effective policy version per audit decision |
| `output/reconciliation.csv` | per source: received = accepted + rejected |
| `output/clean_log.csv` | rows changed by every cleaning step |
| `docs/metrics.md` | metrics 1, 2, 8 and 9 with the policy behind each number |

Current numbers: 937,752 activity rows become 927,053 accepted plus 10,699 rejected. Across all sources, 11,313 records are rejected, and every source reconciles exactly.

## Cleaning decisions

Every data problem, how it was detected, its count and the decision taken (with the function that implements it) is logged in [`docs/decisions.md`](docs/decisions.md).

Integration corrections and runnable regression examples: [docs/integration_gap_fixes.md](docs/integration_gap_fixes.md).
