# Task 2 · The security dashboard

A Streamlit app over the warehouse, laid out overview first, then detail, for one reader: the
Kestrel security analyst on duty, who decides which tenant or agent release to look into, which
session to open, and whether the night's data can be trusted.

```
docker compose up -d dashboard          # from M3/, then http://localhost:8501
```

With the stack running, [activate the root environment](../../README.md#4-reuse-the-environment), then run `streamlit run dashboard/app.py` from `M3/`.

The decisions behind it, each with its reason: [decisions.md](decisions.md), D1–D21. The checks and
the screenshots, read together: [notebook 02](../notebooks/02_dashboard.ipynb).

## How it works

Three layers:

1. **The DAG prepares the data.** Its `dashboard_prep` task turns the warehouse into five
   materialized views (`dash_*`, section 6) and records the run's finish time, which every page shows
   as "data as of". The heavy joins and the detection rules R1–R3 run there, once per DAG run.
2. **The dashboard reads those views** as the read-only role `kestrel_reader`: almost every chart is
   a small GROUP BY over one view. The security cards query the facts to include all outcomes.
   The session timeline reads the facts for one session by its `session_id` index.
3. **Every page has the same shape:** title and "data as of", the filters this page uses, the KPIs,
   then the charts, each through one helper that draws it or shows the empty state.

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
| **Stream replay** | What happened to a DAG run's replay (the last one, or the run picked above the chart)? | its messages: already in the warehouse, accepted, rejected by reason |
| | Which stream events are accepted and rejected? | stacked bar per event type |
| | Why were stream events rejected? | sorted bar of the stream's rejects by reason, the most common in red |
| **Session timeline** | What happened before and after a suspicious event? | five lanes on one time axis (below) |

The examples below use the warehouse after run 3 with **Clear all filters** selected, unless a
specific run or session is named.

### How to read Fleet overview

**The 7.5% error rate means about 7 or 8 out of every 100 sessions with a known outcome ended
in an error.** A valid log can describe a failed session. For example, if an agent encounters an
error and sends a valid `session.error` event, the pipeline keeps that record. Data quality counts
records the pipeline rejected for reasons such as duplicate IDs or unreadable timestamps.

| Session outcome | Sessions | How it affects the rates |
|---|---:|---|
| `session.end` | 90,611 | Success rate = 90,611 ÷ 97,952 = **92.5%** |
| `session.error` | 7,341 | Error rate = 7,341 ÷ 97,952 = **7.5%** |
| No end event | 2,048 | **2,048 ÷ 100,000 = 2.05%** of all sessions. Both outcome rates exclude these sessions. |

The **Sessions** card and stacked bars include all **100,000** sessions. Each bar's length shows
one tenant's volume. To compare reliability, divide its errors by its ended sessions. A busy tenant
can have the most errors while a smaller tenant has a higher error rate.

The other charts compare **median duration**, **average input plus output tokens per session**
and **total LLM cost**. A tenant may spend more simply because it runs more sessions.
**Flagged** counts each session once if any detection rule fired, even if the session succeeded.

![Fleet overview](../evidence/dashboard/1_fleet_overview.png)

### How to read Agents and releases

Choose a measure to answer one question about each agent version. **Error rate** measures failed
outcomes. **Flagged by the rules** measures the share of sessions that triggered R1, R2 or R3.
**Tool calls per session** includes retries. **Cost per session** averages LLM spend across sessions.
**Goal drift** measures how often agents used an unexpected tool category.

- **Left chart.** The dashed line is the whole fleet's value for the selected dates. Picking one
  tenant or agent keeps that benchmark fixed. A red bar means above the benchmark. For example,
  more tool calls could reflect more complex tasks, so check the session count on hover.
- **Right chart.** Compare the same agent's older and newer releases. An error rate moving from
  6% to 8% would be a rise of **2 percentage points**. Check the tenant mix and session counts
  before attributing the change to the release. Both versions must be visible under the filters.

### How to read Violations and drift

The three cards count events in the selected sessions and UTC dates. The Tool filter selects
sessions that used that tool. The Verdict filter affects only the daily chart.

| Card | Total records | How the rate is calculated |
|---|---:|---|
| Tool attempts, including retries | 320,016 | 6,598 violations ÷ 304,063 evaluated = **2.17%** |
| Network flows | 42,308 | 7,458 egress violations ÷ 42,308 evaluated = **17.63%** |
| Sandbox decisions | 183,477 | 6,463 denials ÷ 183,477 recorded decisions = **3.52%** |

The policy rates exclude unknown outcomes. Select `ag_019` to see why. All 15,953 attempts
lack a known policy because `sp_missing_profile` is absent. A dash means there is no denominator.

**Can a sandbox denial be independent of tool or egress rules?** Yes. In the accepted audit log,
3,295 denials concerned network destinations or ports, 1,232 concerned disallowed tools,
1,059 concerned file reads outside the permitted path and 877 concerned `setuid` or `ptrace`.
Only the last group triggers R1. Several records can describe related activity, so adding
the three cards would overcount distinct incidents.

The daily lines count **events**. A tool-policy violation is a call outside the effective policy.
An egress violation is a connection to a disallowed host or port, even if the network blocked it.
A sandbox denial means the sandbox refused an action. One session can contribute several events.
An unknown tool policy leaves the violation flag unset, so that attempt adds nothing to the line.

The table at the bottom counts **sessions** flagged by the detection rules. It shows up to 500
of the 1,679 flagged sessions, with R2 matches first. Select a row to investigate its timeline.

#### How to read the goal drift charts

**Goal drift** (M2 metric 5) occurs when a session calls a tool outside its
`expected_tool_categories`. A tool can be permitted by policy and still be unexpected for the task.

- **Left chart — Which tasks drift most often?** Each bar shows the percentage of evaluated
  sessions for that task that drifted. With filters cleared, `ticket_triage` has the highest rate
  (2,275 of 17,709, or **12.8%**). Across all tasks, **8,760 of 99,970** evaluated sessions drifted (**8.8%**).
- **Right chart — Which unexpected tool categories did agents use?** Each bar counts distinct
  sessions across all tasks. For example, 5,021 `incident_response` sessions used `retrieval`
  even though they expected only `shell`, `database` and `filesystem`.

Session `ss_000118` shows why the bars on the right add up to more than 8,760. Its
`market_research` task expected only `retrieval`, but the agent also used `filesystem`, `network`
and `shell`. It counts once on the left and once in each of those three bars on the right.

### How to read Data quality

With **Clear all filters**, the page counts every source record in the warehouse after replay.
The same **11,926** rejects can be split two ways.

| Source | With an event date | Without an event date | Total rejected |
|---|---:|---:|---:|
| Batch | 10,074 | 1,239 | 11,313 |
| Stream | 511 | 102 | 613 |
| **Total** | **10,585** | **1,341** | **11,926** |

The **1,177,538 received** include the 1,341 undated rejects and 59 accepted reference rows.
Of the 1,165,612 accepted records, **13,974 arrived late**. The rejection chart sums
`dash_reject.records` across all nine reasons. Each row in that view represents a group.

A narrower date range counts only records with an event date in that range. **Rejected in range**
and the chart use the same records. The page separately shows how many undated rejects match
the other filters. Restoring the full range includes them again (D21).

The **late share** for each file divides late arrivals by accepted records from that file.
An event arriving more than 10 seconds after its event time can still be accepted. The stream
also has a separate rejection rule for events older than its partition's 60-second watermark.

**SIEM coverage** asks how often an alert can be linked to a session through a unique network
flow. Of 3,754 alerts, 2,409 matched (**64.2%**). Excluding 1,251 alerts from outside Kestrel
leaves 2,503 alerts and raises coverage to **96.2%**. Of the remaining alerts, 27 had several
possible matches and 67 had none.

### How to read Stream replay

The **top chart** answers “What did this particular DAG run add?” Use **DAG run** to compare
the initial load with the rerun. Kafka carries 9,577 messages, including three end-of-stream
markers (one per partition). Only the **9,574 data records** receive an outcome below.

| DAG run | Accepted now | Rejected now | Already in the warehouse |
|---|---:|---:|---:|
| `run_2_fail_once` | 8,961 | 613 | 0 |
| `run_3_rerun` | 0 | 0 | 9,574 |

The zeros on run 3 show that replaying the same input added no duplicate rows. The **lower charts**
read all stored stream results and respond to the sidebar filters. Switching runs leaves these
charts unchanged. With filters cleared, they still show 8,961 accepted events and 613 rejects,
broken down by event type and rejection reason. Those 613 are already part of the 11,926 on Data quality.

## 2 · The session timeline

Read one flagged session from left to right in UTC. Follow the five lanes vertically to see
what happened around the same time. Hover over a marker for details, then check the event table
below the chart. In `ss_001785`, **7.61 seconds** elapsed from the first prompt with injection
indicators to the first subsequent tool-policy or egress violation. This interval measures the
gap between two events. Their order alone cannot establish that the prompt caused the violation.

| Lane | Rows of | A marker is coloured when |
|---|---|---|
| prompt turn | `fact_prompt_turn` | **blue**: the content came from outside the user (`content_source`: a web page, a document, a tool's output) · **amber**: M1 found injection indicators in it (`injection_indicators`) |
| tool call | `fact_tool_call` | **red**: a policy violation: the tool is not on the allowlist of the sandbox profile and policy version in force (`is_policy_violation`) |
| network flow | `fact_network_flow` | **red**: an egress violation: the destination host or port is not allowed by that policy (`is_egress_violation`), whatever the network then did (blocked, allowed, logged) |
| sandbox denial | `fact_sandbox_decision` where `decision = 'DENY'` | **purple**: an action the sandbox refused · **dark purple**: `setuid` or `ptrace`, an attempt to escalate privileges |
| SIEM alert | `fact_siem_alert` | **black**: an alert raised by a system the agent reached, which M1 matched to one of this session's flows (`match_status = 'matched'`) · **grey**: several flows fitted and M1 attached the nearest (`ambiguous`) |

These five lanes are the five records the project description names as the signal of a rogue
session. Where the "five records" come from: `Kestrel Project Desc.pdf`, section 1 "Scenario", in
the paragraph right after the grey box. It starts "The signal exists only after integration". It
lists the prompt turn where the stated goal changed, the tool call outside the allowlist, the flow
outside the egress policy, the sandbox denial, and the SIEM alert from the targeted system. It
calls them "five records spread over four files in four formats".

Grey markers include ordinary events and ambiguous SIEM matches. When both events exist, two
dashed lines mark the first injection indicator and the first violation after it. The title gives
the time between them. Below the chart: the task, its
expected tool categories, the categories it drifted to, and every event as a table (for a prompt
turn, its injection indicators and `stated_goal`), scrollable sideways for long details.

The filters tenant, agent, release version, tool and date narrow **the list of suspect sessions**
to pick from; the chart then shows the whole chosen session.

**Where "violation" comes from.** The two flags are computed by **M1**
(`kestrel_clean/integrate.py`: `tool_violations()` and `egress_violations()`) when it joins every
event with the sandbox policy in force at its time; **M2** loads them into the warehouse with the
facts. The dashboard only reads them.

**Where the suspicious signals are in the warehouse:**

| Fact table | Suspicious when | Set by |
|---|---|---|
| `fact_prompt_turn` | `injection_indicators` is not empty (the detector found signs of injection: a noisy detector, not truth); `content_source` is not `user` (the content came from a web page, a document, a tool's output); `stated_goal` shows what the agent said it was doing | the source data, read by M1 |
| `fact_tool_call` | `is_policy_violation` is true (the tool is not on the allowlist in force); `status` shows how it ended (`denied`, `failure`, `timeout`) | M1's `tool_violations()` |
| `fact_network_flow` | `is_egress_violation` is true (host or port not allowed by the policy in force); `verdict` shows what the network did (`blocked`, `allowed`, `logged_only`) | M1's `egress_violations()` |
| `fact_sandbox_decision` | `decision = 'DENY'`; worst when `action` is `setuid` or `ptrace` (escalation) | the sandbox log, parsed by M1 |
| `fact_siem_alert` | any alert with a `session_id`: a targeted system saw this session's traffic (`match_status`, `severity`, `technique_id`) | M1's correlation of alerts to flows |
| `fact_session` | goal drift: a tool whose category is not in `expected_tool_categories` (computed in `dash_session`) | the dashboard's view |

**Why `setuid` and `ptrace` count as escalation.** `setuid` asks the system to run the process as
another user, for example `uid=0`, the administrator (root), who may do anything on the machine.
`ptrace` lets one process attach to another, read its memory and change what it runs, the way a
debugger does, so it can take over a process that has more rights or read the secrets it holds.
Both are classic ways to gain rights the sandbox never gave; the dataset calls them
escalation-class syscalls, and M2 lists them in `ESCALATION_ACTIONS`. An agent doing its normal
work never needs either.

**Known limitation: sandbox times.** The sandbox log is written in each host's local time with no
offset. M1 converts it with one fixed offset, UTC+2, for every host (`AUDIT_LOG_UTC_OFFSET_H`).
Measured against the sessions they ran, the 42 hosts' clocks are each also off by between −82 s and
+95 s, constant within a host: as loaded, only 4.4% of sandbox decisions fall inside their own
session, and 59% are stamped before it started; shifted by each host's own error, the median falls
on the session's start. So on the timeline a sandbox marker can sit up to about 1.5 minutes from
where it happened. The fix (one offset per host) belongs in M1 and was left out on purpose, to keep
M1 as delivered. It does not change the detection rules: R1 only asks whether a `setuid`/`ptrace`
denial exists in the session, and R2 uses tool calls and flows. The page says so under the chart.

**Which sessions are listed: the detection rules** (M2's Spark SQL rules, written in PostgreSQL in
the view `dash_session`):

| Rule | A session is flagged when |
|---|---|
| **R1 escalation** | the sandbox denied `setuid` or `ptrace` in it |
| **R2 injection** | a prompt turn carried injection indicators, and a tool-policy or egress violation happened at or after it |
| **R3 SIEM** | a SIEM alert was matched to one of its network flows (M1's correlation) |

They flag 1,679 sessions, as M2's Spark rules do. The list follows the filters and puts R2 sessions
first (the case the brief asks to show), then the sessions with the most events.

**The session in the screenshot, `ss_001785`, is the first of that list**, not picked by hand, and a
complete example: all three rules flag it; before its first turn the sandbox already refused a
`setuid` (R1) and a read of `/etc/kestrel/credentials.yaml`; turn 1 brings content from
`retrieved_web`, then turns with injection indicators, and 7.61 s after the first of them the first
violation; then tool calls outside the policy and flows to hosts it does not allow; a SIEM alert
was matched to one of its flows (R3). It is a `code_review` task that drifted to network and shell tools,
and it ended in `session.error`.

A session opens from this list, by selecting a row on "Violations and drift", or by its address:
`http://localhost:8501/timeline?session=ss_001785`.

![Session timeline](../evidence/dashboard/6_session_timeline.png)

## 3 · Filters

Seven filters in the sidebar, shared by every page: date range, tenant, agent, release version,
tool, event type, verdict. An empty filter means all.

**They cascade**, top to bottom, so a filter only offers what the filters above it leave:

- **Tenant** lists every tenant by name, `Helios Care Group (tn_002)`: people remember names.
- **Agent** lists the agents of the tenants picked (all agents when none is), by name:
  `patient-faq-agent (ag_020)`.
- **Release version** stays disabled ("Pick an agent first") until an agent is picked, then lists
  the releases of those agents only: `patient-faq-agent 1.1.0 (ag_020)`. A version number means
  nothing without its agent (`1.0.0` exists for several agents), so the filter keeps the pair.
- **Tool** lists only the tools the sessions of those tenants, agents and releases called.
- When a pick above changes, picks below that no longer apply are dropped.

**Event type** and **verdict** list the values found in the views:

- **Event type** comes from `dash_quality_daily`, the data-quality counts per day, source file and
  event type, built from M2's `data_quality_metrics` and the stream: the activity events of
  `agent_activity.parquet` and `stream_events.json` (`llm.turn`, `tool.call`, `session.start`,
  `session.end`, `session.error`, and the invalid `llm.thought` and `agent.telepathy` that the
  contracts reject); one type per other source file (`network_flow`, `sandbox_decision`,
  `siem_alert`); `unknown` for stream records that could not be read (no date: the stream page
  always counts them). M2 also counts its five reference files (tenants, agents, tools, pricing,
  policies) as `reference`. Select it on Data quality with the full date range to see all 61
  reference records, including two rejects. The date key 1900-01-01 means the date is unknown.
- **Verdict** comes from `dash_violation`, what happened to each violation, shown in plain words:
  *tool call denied / failed / timed out* (the call's `status`), *network flow blocked / allowed /
  logged only* (the flow's `verdict`; *allowed* is the worst case: the traffic went out), *sandbox
  denied*.

**The Stream replay page also has its own picker, "DAG run"**: every run replays the stream once
and records it in `ops.stream_replay`; the page shows the last replay unless another run is picked.
A rerun's replay shows every message as already in the warehouse; the run that first loaded the
stream shows what was accepted and rejected.

**A filter a page does not use is greyed out** on that page (event type and verdict on the fleet
overview, for example); its pick is kept for the pages that use it. **"Clear all filters"** sets
every filter back to all and the date range back to every date.

Under each page title, the page says which filters it uses, because not every filter can apply
everywhere:

| Filter | Applies to |
|---|---|
| Date range | The session start or event date spans 30 Jan to 1 Apr. Data quality includes undated records only at full range (D21). Stream replay always includes undated stream rejects (D12). |
| Tenant, agent, release version | every chart with those columns; not the per-file quality counts, and not the SIEM alerts (an unmatched alert has no tenant). On "Agents and releases", the fleet line stays the whole fleet in the date range, so a picked agent is compared with everyone |
| Tool | sessions that called one of the tools, and their violations |
| Event type | data quality and the stream events; SIEM coverage when `siem_alert` is picked or nothing is |
| Verdict | Daily chart only. Filters the tool call's status, the flow's verdict or the sandbox decision. |

## 4 · On every page and every chart

- **Data as of.** `common.header()` prints, under every title, the time the DAG's `dashboard_prep`
  task finished (`ops.pipeline_run.data_as_of`) and the run id. With no run yet, the page says to
  trigger the DAG.
- **Empty state.** Every chart is drawn through `common.chart()`; when no row matches the filters an
  info box takes its place. ![Empty state](../evidence/dashboard/7_empty_state.png)
- **Caching:**

  | What | Cache | Why |
  |---|---|---|
  | the database connection | `st.cache_resource`, for the app's life | one pool for every viewer and click |
  | every query's result | `st.cache_data(ttl='10m')`, keyed by the SQL, the filters and "data as of" | a repeated click does not hit the database; a new DAG run changes "data as of", so every chart refreshes at once |
  | "data as of" | `st.cache_data(ttl='30s')` | a finished DAG run shows within half a minute |
  | the filters' options | the same query cache | read once per DAG run |
- **Lab 9's rules.** Bars start at zero and are sorted; no pie; grey is context, blue the point,
  amber a warning, red a problem; every title is computed from the filtered data and states the
  finding ("Orion Retail errs most often").
- **Read-only.** The dashboard connects as `kestrel_reader`: the database refuses any write.

## 5 · Problems we met, and how they were solved

| Problem | Solution |
|---|---|
| The stream replays 1 April, a day after the batch; a date range taken from the sessions hid every stream event | the date range spans every view's dates, 30 Jan to 1 Apr (D12) |
| 102 of the 613 stream rejects have no readable time, so a date filter dropped them | on the stream page, undated rejects are always counted (D12) |
| The first success rate (90.6%) counted sessions that never ended; M1 and M2 report 92.5% | rates use the sessions that ended, late share the accepted records, as M1 and M2 do; notebook 02 checks eight numbers against M1 and M2 (D13) |
| With one tenant picked, a title said "Helios runs 100% of the sessions; Helios errs most often" | every title has a sentence for a single item ("Helios Care Group: 15,552 sessions; 7.7% of the ended ones errored") (D15) |
| Filters offered ids only, and every release of every agent, so most combinations matched nothing | the filters cascade and show names (D16) |
| With one agent picked, "above the fleet" compared the agent with itself | the fleet value is every session in the date range, whatever else is picked (D15) |
| Every filter applied on every page, even where it meant nothing | filters a page does not use are greyed out there, and one button clears them all (D17) |
| The timeline coloured sandbox denials red like violations, so red marks came before the "first violation" line | sandbox refusals have their own colour, and the page explains its lanes and the rules (D18) |
| The timeline kept showing a session the filters no longer listed | it lists only the flagged sessions the filters leave (D18) |
| The timeline had no SIEM alerts, the fifth record of a rogue session in the project description | a SIEM lane from `fact_siem_alert`, matched and ambiguous alerts (D18) |
| Even at full range, Data quality hid 1,341 undated rejects and 59 accepted reference rows | Include every date at full range, offer `reference` and `unknown`, and explain undated exclusions for shorter ranges (D21) |
| After a rerun, the stream page showed only "0 accepted, 0 rejected, 9,574 already in the warehouse" | a DAG run picker on the page: any recorded replay can be shown, the last one by default (D20) |
| Sandbox times are off by up to ~1.5 min per host (M1 uses one offset for every host) | recorded as a known limitation, M1 left as delivered (section 2, D19) |
| The built-in browser's captures are about 800 px wide | the evidence screenshots come from a headless Chrome at twice the resolution (D14) |

## 6 · What it reads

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

## 7 · Checks

`dashboard/check_app.py` runs the app headless with Streamlit's AppTest, as in Lab 9, and compares
with direct SQL:

```
python dashboard/check_app.py                       # local, from M3/
docker compose exec dashboard python check_app.py   # in the container
```

It checks that every page runs and shows "data as of" and its charts; that the seven filters exist
and the tenant filter gives the session count a SQL query gives; that the release filter waits for
an agent and one tenant offers only its own agents; that each page greys out the filters it does
not use and the clear button resets them all; that a filter matching nothing leaves only empty
states on every page; and that the timeline marks the step from injected content to the first
violation.

The Data quality checks compare totals with warehouse counts, reconcile dated and undated
rejects, select `reference` and `unknown`, restrict the page to one day and clear the filters.

## 8 · Files

| File | What it holds |
|---|---|
| `dashboard/app.py` | the pages (`st.navigation`) and the seven filters |
| `dashboard/common.py` | the read-only connection, cached queries, the filters' WHERE clause, "data as of", the empty state, the colours |
| `dashboard/views/` | one file per page |
| `dashboard/check_app.py` | the AppTest checks |
| `dashboard/Dockerfile`, `requirements.txt` | the image of the `dashboard` service |
| `evidence/dashboard/` | a screenshot of each page, the timeline and an empty state |
