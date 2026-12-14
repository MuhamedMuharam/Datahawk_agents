# Kestrel · Investigating rogue AI agents

**Kestrel is a fictional software-as-a-service platform that hosts autonomous AI agents.** Each customer, or *tenant*, runs its own fleet of agents. A bank might use one to analyze claims, a hospital group to triage support tickets, and a logistics company to investigate operational incidents.

Each time an agent takes on a task, it starts a *session*. It uses a large language model to plan its next step and can call tools to fetch web pages, query databases, run shell commands, send email or read files. Each agent runs in a sandbox whose policy specifies which tools it may use, which destinations it may contact, which files it may access and how much memory and runtime it gets.

**This repository builds the data pipeline that helps analysts investigate when an agent crosses those boundaries.** It brings together records from Kestrel and the systems its agents contact, checks actions against the policy in force at the time, and reconstructs each session on a single timeline.

[Run the pipeline](#run-the-full-pipeline) · [Architecture](M3/docs/architecture.md) · [Dashboard screenshots](M3/evidence/dashboard/README.md) · [Query the warehouse](#optional-analyst)

## How an agent can go off task

Imagine a market research agent comparing competitors' products. One web page contains instructions aimed at the agent. The agent treats those instructions as part of its assignment and starts trying to read restricted files and contact an internal service. This is an **indirect prompt injection**. The agent can keep running normally while its goal changes.

An analyst needs to know what the agent saw, what it tried to do, and which actions succeeded. The evidence is spread across four files.

| Source | What it tells the analyst |
|---|---|
| `agent_activity.parquet` | What goal did the agent report at each model turn? Which tools did it call? |
| `network_flows.csv` | Which host and port did it try to reach? Did the network allow or block the connection? |
| `sandbox_audit.log` | Which actions did the sandbox allow or deny, and why? |
| `siem_alerts.json` | Did the security monitoring system on the receiving side raise an alert? |

The systems use different formats, their clocks can disagree, and external alerts lack Kestrel session IDs. The pipeline normalizes timestamps to UTC, resolves agent and tool versions, and matches alerts to network flows by source, destination and time. It preserves ambiguous matches so analysts can see where the evidence is uncertain.

## Investigate a session

For a worked example, [view the timeline for `ss_001785`](M3/evidence/dashboard/6_session_timeline.png) or open **Session timeline** in the [dashboard](M3/docs/dashboard.md) and enter that ID. This code-review agent encountered suspicious instructions in retrieved content. Its first subsequent policy violation occurred **7.61 seconds** later. The timeline also shows a denied privilege change and a security alert linked to one of its connections.

The pipeline flags a session for review when any of three rules fires. A flag gives an analyst a reason to investigate. The timing alone cannot establish what caused the agent's behavior.

| Signal | Evidence |
|---|---|
| Privilege escalation | The sandbox denied a `setuid` or `ptrace` operation. |
| Possible prompt injection | A prompt carried injection indicators and a tool or network policy violation occurred at or after that turn. |
| External security alert | An alert from a security information and event management (SIEM) system matched a unique network flow in the session. |

## How the data moves

Airflow coordinates batch ingestion, Kafka replay, Spark analytics and the dashboard refresh. The Streamlit dashboard and the read-only Model Context Protocol (MCP) server query the same PostgreSQL warehouse.

| Component | What it does | Start here |
|---|---|---|
| [M1 · Data quality](M1/README.md) | Profiles nine batch files, cleans and reconciles records, resolves policies and builds a canonical event timeline. | [Cleaning decisions](M1/docs/decisions.md) |
| [M2 · Warehouse and analytics](M2/README.md) | Validates data with Pydantic and Pandera, loads PostgreSQL, writes partitioned Parquet, replays Kafka events and runs Spark analyses. | [Warehouse](M2/docs/warehouse.md) · [Streaming](M2/docs/streaming.md) · [Analytics](M2/docs/analytics.md) |
| [M3 · Orchestration and investigation](M3/README.md) | Runs the pipeline on demand, refreshes dashboard views and provides read-only query tools for an optional Ollama analyst. Includes a synthetic test day. | [DAG](M3/docs/orchestration.md) · [MCP](M3/docs/mcp.md) · [Synthetic data](M3/docs/synthetic.md) |

The included [telemetry dataset](kestrel-telemetry-pack-v1/) is **entirely synthetic**. It contains 100,000 batch sessions and a separate replay of 9,574 stream events. The pipeline reads the source files in place, records rejected events with their reasons and preserves the source identifiers for investigation.

## Reading the results

| Question | Result on the included data |
|---|---|
| How many sessions need review? | The three rules flag **1,679** distinct sessions. One session can trigger several rules. |
| How well do the rules identify confirmed rogue sessions? | On the **6,037 labelled sessions**, the rules achieve **96.95% precision** and **99.85% recall**. Labels are used only for evaluation. |
| How often did tool calls violate policy? | **6,598 of 304,063** evaluated attempts violated policy (**2.17%**). Another **15,953** attempts lack a known policy and are excluded from the rate. |

The dashboard separates policy violations from enforcement outcomes. For example, a blocked connection to a forbidden port still records an attempted violation. A sandbox denial may describe the same action, so adding the event counts can double-count incidents.

## Run the full pipeline

Start Docker Desktop with at least 8 GB of memory available. Stop any separate M2 stack first. The M3 stack includes the services for the full pipeline and uses default local settings without an `.env` file.

From the repository root, run the following commands.

```sh
cd M3
docker compose up --build -d
docker compose ps
```

Once the scheduler and webserver are ready, sign in to [Airflow](http://localhost:8080) with the local username and password `airflow`. Trigger `kestrel_pipeline` in the UI or run this command from `M3/` once the DAG is available.

```sh
docker compose exec airflow-scheduler airflow dags trigger kestrel_pipeline
```

After the DAG succeeds, open the [dashboard](http://localhost:8501). Check the run ID under the page title. To investigate a flagged session, open **Violations and drift** and select a row to view its timeline.

Use `docker compose stop` in `M3/` to pause the stack and `docker compose start` to resume it with the existing containers and data.

## Local Python setup

Use one **Python 3.12** environment at `.venv/` in the repository root for all commands and notebooks. The [root requirements file](requirements.txt) includes the pipeline, Spark client, dashboard, MCP server, analyst and notebook dependencies. Airflow and the other infrastructure services run in Docker.

### 1. Create and activate the environment

Start in the repository root. Choose the commands for your shell.

**Windows PowerShell**

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**macOS or Linux**

```sh
python3.12 -m venv .venv
source .venv/bin/activate
```

### 2. Install the dependencies

Run these commands once from the root with the environment active. The [build constraint](M3/build-constraints.txt) pins the build tools needed to compile the Spark client.

```sh
python -m pip install --upgrade pip
python -m pip install --build-constraint M3/build-constraints.txt -r requirements.txt
```

### 3. Configure Jupyter

Run the following commands from the root. The first adds the local packages to the environment's import path so they work from any notebook directory. The second registers the shared kernel.

```sh
python -c "import sysconfig; from pathlib import Path; (Path(sysconfig.get_path('purelib')) / 'kestrel.pth').write_text(''.join(str(Path(d).resolve()) + '\n' for d in ('M1','M2','M3')), encoding='utf-8')"
python -m ipykernel install --user --name kestrel --display-name "Kestrel (Python 3.12)"
```

Select **Kestrel (Python 3.12)** for the [data quality](M1/notebooks/), [warehouse and analytics](M2/notebooks/) and [application](M3/notebooks/) notebooks. In your editor, select the Python interpreter inside the root `.venv`.

### 4. Reuse the environment

Activation persists when you change directories. In each new terminal, activate the existing environment once, then run commands from the relevant project folder.

| Starting directory | PowerShell | Windows cmd | macOS or Linux |
|---|---|---|---|
| Repository root | `.\.venv\Scripts\Activate.ps1` | `.venv\Scripts\activate.bat` | `source .venv/bin/activate` |
| `M1/`, `M2/` or `M3/` | `..\.venv\Scripts\Activate.ps1` | `..\.venv\Scripts\activate.bat` | `source ../.venv/bin/activate` |

## Optional analyst

After the pipeline has populated the warehouse, activate the Python environment and run these commands from `M3/`. On the first run, wait for `pull-model` to finish downloading the model before asking a question.

```sh
docker compose --profile agent up -d
docker compose logs pull-model
python -m kestrel_m3.agent.loop "How many sessions ended with an error?"
```

The agent prints its MCP tool calls and answer. See the [M3 guide](M3/README.md) for configuration, checks and troubleshooting.
