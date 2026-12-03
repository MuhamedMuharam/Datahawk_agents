# Task 2 · The security dashboard

A Streamlit app over the warehouse, laid out overview first, then detail, for one reader: the
Kestrel security analyst on duty, who decides which tenant or agent release to look into, which
session to open, and whether the night's data can be trusted.

```
docker compose up -d dashboard          # from M3/, then http://localhost:8501
```

Locally, with the stack up: `cd M3`, activate `.venv`, then `streamlit run dashboard/app.py`.

The decisions behind it, each with its reason: [decisions.md](decisions.md), D1–D11. The checks and
the screenshots, read together: [notebook 02](../notebooks/02_dashboard.ipynb).

## 1 · Pages and charts

| Page | Question | Chart |
|---|---|---|
| **Fleet overview** | Which tenant runs the most sessions, and which errs most often? | stacked bar per tenant: succeeded · errored · no end event |
| | Which tenant has the longest sessions, uses the most tokens, costs the most? | three sorted bars per tenant: median duration, tokens per session, cost |
| **Agents and releases** | Which agent and release is worst on a measure (error rate, flagged share, tool calls, cost, goal drift)? | sorted bar per agent · release, red above the fleet value (dashed line) |
| | Did a new release change the agent? | older and newer release side by side, for each agent with two |
| **Violations and drift** | When did policy and egress violations happen? | daily line per kind: tool policy, egress, sandbox deny |
| | Which tasks drift from their expected tools, and to what? | sorted bars: drift rate per task category; unexpected tool categories |
| | Which sessions should I open? | the sessions R1, R2 or R3 flag; selecting a row opens its timeline |
| **Data quality** | Why are records rejected? | sorted bar of rejects by reason |
| | Which source sends late events? | sorted bar of the late share per source file |
| | How many SIEM alerts can we tie to a session? | bar per match status; the title gives the coverage |
| **Stream replay** | What happened to the last replay? | its messages: already in the warehouse, accepted, rejected by reason |
| | Which stream events are accepted and rejected? | stacked bar per event type |
| **Session timeline** | How did this session go from injected content to its first violation? | four lanes on one time axis (below) |

Every page starts with the KPIs it needs (sessions, success and error rate, cost, flagged sessions;
records received, rejected, late; the last replay's counts).

![Fleet overview](../evidence/dashboard/1_fleet_overview.png)

## 2 · The session timeline

One suspect session: its prompt turns, tool calls, network flows and sandbox denials as four lanes
on one time axis (UTC). Colour and shape carry the meaning: grey is normal, blue is a turn whose
content came from outside the user (`content_source`), amber a turn with injection indicators, red a
violation (a tool call outside the policy in force, a flow to a host the policy does not allow, a
sandbox denial). Two dashed lines mark the first injected content and the first violation, and the
title gives the time between them. Below the chart: the task, its expected tool categories, the
categories it drifted to, and every event as a table.

A session is picked from the list of flagged sessions, by selecting a row on "Violations and drift",
or by its address: `http://localhost:8501/timeline?session=ss_001785`.

![Session timeline](../evidence/dashboard/6_session_timeline.png)

## 3 · Filters

Seven filters in the sidebar, shared by every page: date range, tenant, agent, release version,
tool, event type, verdict. An empty filter means all. Under each page title, the page says which
filters it uses, because not every filter can apply everywhere:

| Filter | Applies to |
|---|---|
| Date range | every chart: the session's start date, or the event's date. It spans 30 Jan to 1 Apr: the batch, then the day the stream replays. Stream rejects whose time could not be read have no date and are always counted |
| Tenant, agent, release version | every chart with those columns; not the per-file quality counts, and not the SIEM alerts (an unmatched alert has no tenant) |
| Tool | sessions that called one of the tools, and their violations |
| Event type | data quality and the stream events; SIEM coverage when `siem_alert` is picked or nothing is |
| Verdict | violations: the tool call's status, the flow's verdict, the sandbox decision |

## 4 · On every page and every chart

- **Data as of.** `common.header()` prints, under every title, the time the DAG's `dashboard_prep`
  task finished (`ops.pipeline_run.data_as_of`) and the run id. With no run yet, the page says to
  trigger the DAG.
- **Empty state.** Every chart is drawn through `common.chart()`; when no row matches the filters an
  info box takes its place. ![Empty state](../evidence/dashboard/7_empty_state.png)
- **Caching.** The connection is a `st.cache_resource`; every query is a `st.cache_data(ttl='10m')`
  whose key includes "data as of", so the next DAG run refreshes every chart.
- **Lab 9's rules.** Bars start at zero and are sorted; no pie; grey is context, blue the point,
  amber a warning, red a problem; every title is computed from the filtered data and states the
  finding ("Orion Retail errs most often").
- **Read-only.** The dashboard connects as `kestrel_reader`: the database refuses any write.

## 5 · What it reads

The five materialized views the DAG's `dashboard_prep` task refreshes
([pipeline/sql/dashboard.sql](../kestrel_m3/pipeline/sql/dashboard.sql)), plus `ops.pipeline_run`
and `ops.stream_replay`, the SIEM alerts, and for one session's timeline the four fact tables by
their `session_id` index.

| View | One row per |
|---|---|
| `dash_session` | session: tenant, agent, release, task, outcome, duration, tokens, cost, tools, goal drift, the rules R1–R3 |
| `dash_violation` | violating tool call, violating flow, or sandbox denial |
| `dash_quality_daily` | day × source file × event type: received, rejected, late |
| `dash_reject` | day × source file × event type × reason × tenant, agent, release |
| `dash_stream` | day × event type × outcome of `stream_events.json` |

The numbers agree with M1 and M2 (notebook 02, section 2): 97,952 sessions ended, success rate
0.9251, LLM cost $4,070.87, 1,679 sessions flagged, goal drift 0.0876, SIEM coverage 0.6417
(0.9624 of the alerts from Kestrel hosts), late share 0.0150.

## 6 · Checks

`dashboard/check_app.py` runs the app headless with Streamlit's AppTest, as in Lab 9, and compares
with direct SQL:

```
python dashboard/check_app.py                       # local, from M3/
docker compose exec dashboard python check_app.py   # in the container
```

It checks that every page runs and shows "data as of" and its charts; that the seven filters exist
and the tenant filter gives the session count a SQL query gives; that a filter matching nothing
leaves only empty states on every page; and that the timeline marks the step from injected content
to the first violation.

## 7 · Files

| File | What it holds |
|---|---|
| `dashboard/app.py` | the pages (`st.navigation`) and the seven filters |
| `dashboard/common.py` | the read-only connection, cached queries, the filters' WHERE clause, "data as of", the empty state, the colours |
| `dashboard/views/` | one file per page |
| `dashboard/check_app.py` | the AppTest checks |
| `dashboard/Dockerfile`, `requirements.txt` | the image of the `dashboard` service |
| `evidence/dashboard/` | a screenshot of each page, the timeline and an empty state |
