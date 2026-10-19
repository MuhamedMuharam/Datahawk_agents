# Datahawk_agents

Team Datahawk's semester project for Data Engineering (Winter 2026): **Kestrel, rogue-agent detection in a multi-tenant agent platform**. We build the data platform that ingests, cleans, correlates and serves Kestrel's telemetry so that rogue agent behaviour becomes detectable.

Start here: [M1/README.md](M1/README.md) explains how to run Milestone 1 and where to start reading; [M1/docs/decisions.md](M1/docs/decisions.md) lists every data problem we found in the pack and how we handled it.

## Repository layout

| Folder | Contents |
|---|---|
| `M1/` | Milestone 1: ingest, profile, clean, canonical activity table, Compose stack, first metrics |
| `M2/` | Milestone 2: PostgreSQL warehouse, Kafka stream, Spark analysis |
| `M3/` | Milestone 3: dashboard and read-only agent |
| `docs/` | Project-wide notes |

## Data

The raw pack `kestrel-telemetry-pack-v1` (about 80 MB, the unzipped course pack) is **committed** in the repository root, so a clean clone has everything the pipeline needs, with no unzip step:

```
Datahawk_agents/
  kestrel-telemetry-pack-v1/
    agent_activity.parquet
    agents.csv
    ...
```

The pipeline only reads it; nothing writes into this folder.

## Local setup

```bash
python3.12 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Each milestone folder has its own run instructions (`docker compose up` from a clean clone).

## Team rules

- Commit your own work from your own GitHub account; individual marks come from commits.
- Collaborators: all team members and `@de-guc`.
