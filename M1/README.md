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
| 4 | Canonical table, policy join, SIEM correlation (`integrate.py`) | next |
| 5 | Metrics 1, 2, 8, 9 (`metrics.py`) | to do |
| 6 | Data dictionary, data-quality findings, clean-clone test (`docs/`) | to do |

## Where to start reading

1. **`notebooks/01_profile.ipynb`**: every problem in the data, found and counted before anything is fixed. Ends with a findings table.
2. **`notebooks/02_pipeline_walkthrough.ipynb`**: the pipeline step by step. Each section calls one function of the module and shows before/after counts. This is the notebook to open to understand everything.
3. **`decisions.md`**: every problem, how it was detected, its count, and the cleaning decision taken (with the function that implements it).
4. **`kestrel_clean/`**: the logic itself. Both notebooks and `docker compose up` call the same functions.

## Layout

```
M1/
  docker-compose.yml        postgres + adminer + pipeline (runs kestrel_clean.run once)
  Dockerfile                pinned python:3.12 image for the pipeline
  .env.example              template for .env: ports, credentials, data and output folders
  requirements.txt          pipeline dependencies, pinned
  decisions.md              log of every data problem and the cleaning decision taken
  kestrel_clean/
    config.py               paths (from env vars), constants, closed enums
    read.py                 phase 1-2: loaders, Parquet schema check, syslog regex, profile()
    clean.py                phase 3: reference data, timestamps -> UTC, dedup, entity
                            resolution, repairs + quality flags, rejection engine
    integrate.py            phase 4 (interface only for now)
    metrics.py              phase 5 (interface only for now)
    run.py                  end to end: read -> clean -> write output/ -> load Postgres
  notebooks/
    01_profile.ipynb
    02_pipeline_walkthrough.ipynb
  output/                   written by the pipeline (silver/ is git-ignored)
  docs/                     data dictionary, data-quality findings, metrics (phase 6)
```

## Before anything: the data

The raw pack is not in git. Unzip `kestrel-telemetry-pack-v1.zip` into the **repository root**, so that this path exists:

```
Datahawk_agents/kestrel-telemetry-pack-v1/agent_activity.parquet
```

(Elsewhere is fine too: set `KESTREL_DATA_HOST_DIR` in `M1/.env` for Docker, or `KESTREL_DATA_DIR` for local runs.)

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

This builds the pipeline image, starts PostgreSQL and Adminer, and runs the pipeline once (about a minute). The pipeline writes `output/` and loads every silver table plus `fact_rejected_record` into Postgres, then exits; Postgres and Adminer keep running. Stop with `Ctrl+C`, and `docker compose down -v` to start again from an empty database.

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

## What the pipeline produces so far

| Output | Content |
|---|---|
| `output/silver/*.parquet` | cleaned tables: activity, network_flows, sandbox_audit, siem_alerts, tenants, agents (Type-2 with `agent_sk`), tools, tool_aliases, model_pricing, policies + child tables |
| `output/rejected_records.parquet` | every rejected record: `source_file`, `source_line`, `record_id`, one `reason` from the closed enum, `raw_payload` |
| `output/reconciliation.csv` | per source: received = accepted + rejected |
| `output/clean_log.csv` | rows changed by every cleaning step |

Current numbers: 937,752 activity rows become 926,323 accepted plus 11,429 rejected. Across all sources, 12,043 records are rejected, and every source reconciles exactly.

## Decisions taken in phase 3 (to be written up in `docs/`)

| Topic | Decision |
|---|---|
| Timezones | Activity, flows: UTC (every `event_time` format arrives ~1 s before `ingest_time`; `dd/mm/yyyy` is day-first). Audit log: fixed UTC+2 on all 42 hosts, no DST, year 2026. SIEM: explicit offsets converted |
| Dedup | Activity: `event_id`, earliest `ingest_time` wins. Audit log: identical line. Flows/SIEM: `flow_id` / `alert_id` (no repeats). Reference tables: natural key |
| Entity resolution | `tn_004 → tn_003` (same company); `v2.3.1 → 2.3.1`; conflicting `ag_007 v2.3.1` row rejected, canonical row kept; `http_get` / `webfetch → tl_web_fetch` |
| Repairs (flagged) | `succeeded → success`; negative `latency_ms` / `input_tokens` / `retry_number` set to null; indicator lists sorted |
| Kept and flagged | missing token counts, `session.start` without `task_id`, `finished_at` before `event_time`, raw-IP flows, missing prices, invalid tenant region |
| Rejected | first reason in the spec's order; `ORPHAN_EVENT` is computed after the other checks, against accepted `session.start` rows only |
