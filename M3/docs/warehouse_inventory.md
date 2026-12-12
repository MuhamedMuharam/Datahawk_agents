# Kestrel warehouse inventory

The M3 pipeline checks **33 PostgreSQL tables and 5 materialized views** in the `public` schema of
`kestrel`. The [third DAG run](../evidence/orchestration/run3_rerun.json) supplies the row counts
below. They describe that completed run, including the Kafka replay. The inventory excludes the
`ops` schema, Airflow metadata and the separate `kestrel_synth` database.

| Layer | Distribution | Total |
|---|---|---:|
| [M2 warehouse](#m2-warehouse) | 7 dimensions + 3 policy bridges + 7 facts + 1 stream table + 4 aggregates | 22 |
| [M2 analytics](#m2-analytics) | 10 Spark analyses + 1 metrics table | 11 |
| [M3 dashboard](#m3-dashboard) | 5 materialized views | 5 |
| **Total** | | **38** |

The [Airflow DAG](../airflow/dags/kestrel_pipeline.py) calls [pipeline steps](../kestrel_m3/pipeline/steps.py)
that reuse M1 and M2. Each section identifies the task that writes the rows. **Grain** means what
one row represents. See the [M2 data dictionary](../../M2/docs/data_dictionary.md) for keys and column definitions.

## M2 warehouse

The `warehouse_load` task runs [load_warehouse()](../../M2/kestrel_m2/warehouse/load.py).
It creates missing tables using the [warehouse schema](../../M2/kestrel_m2/warehouse/schema.sql)
and loads the batch in one transaction. The cleaned datasets are called **silver**. The canonical
activity dataset puts events from multiple sources into a common format.

### Dimensions and policy bridges

The loader uses the [file catalogue](../../M2/kestrel_m2/beyond_tables/catalog.py),
[DuckDB policy extraction](../../M2/kestrel_m2/beyond_tables/policies.py) and
[dimension builders](../../M2/kestrel_m2/warehouse/dimensions.py). Each bridge expands a list
from a policy version into individual rows.

| # | Table | Rows | Grain | Source and transformation |
|---:|---|---:|---|---|
| 1 | `dim_source_file` | 11 | File version | Catalogue the [raw pack](../../kestrel-telemetry-pack-v1/) by path and SHA-256. |
| 2 | `dim_tenant` | 5 | Canonical tenant | Clean `tenants.csv` and merge alias `tn_004` into `tn_003`. |
| 3 | `dim_agent` | 21 | Agent and release | Clean `agents.csv` and derive the active window for each release. The 21 versions belong to 14 agents. |
| 4 | `dim_tool` | 17 | Tool version | Use accepted, deduplicated rows from `tools.csv`. |
| 5 | `dim_policy` | 10 | Sandbox profile and policy version | Flatten `sandbox_policies.json` and join accepted policy versions to their resolved effective windows. |
| 6 | `dim_date` | 63 | Calendar day or unknown date | Generate the calendar using the pack range and timestamps from canonical events and rejects. Key 0 covers unknown dates. |
| 7 | `dim_time` | 1,440 | Minute of day | Generate all 24 × 60 minutes and assign hour bands. |
| 8 | `policy_allowed_tool` | 33 | Policy version and tool | Expand the tool allowlist in `sandbox_policies.json`. |
| 9 | `policy_egress_host` | 19 | Policy version and host pattern | Expand the egress allowlist in `sandbox_policies.json`. |
| 10 | `policy_denied_port` | 29 | Policy version and port | Expand the denied ports in `sandbox_policies.json`. |

### Facts and stream activity

The [fact builders](../../M2/kestrel_m2/warehouse/facts.py) combine canonical events with silver
records and warehouse keys. Later, `stream_analytics.replay` sends `stream_events.json` to Kafka
through the [producer](../../M2/kestrel_m2/streaming/producer.py). The
[consumer](../../M2/kestrel_m2/streaming/consumer.py) writes both outcomes in `stream_analytics.consume`.

| # | Table | Rows | Grain | Source and transformation |
|---:|---|---:|---|---|
| 11 | `fact_session` | 100,000 | Session | Group `agent_activity.parquet` events by session. Pair the start with the earliest terminal event and count turns and attempts. |
| 12 | `fact_prompt_turn` | 409,085 | LLM turn | Select `llm.turn` events from activity. Compute token cost with the price in `model_pricing.csv` effective at turn time. |
| 13 | `fact_tool_call` | 320,016 | Tool attempt, including retries | Select `tool.call` events from activity and evaluate the allowlist in force at call time. |
| 14 | `fact_network_flow` | 42,308 | Network flow | Enrich `network_flows.csv` with session context and the effective egress policy. |
| 15 | `fact_sandbox_decision` | 183,477 | Audit line | Parse `sandbox_audit.log` into actions, targets and decisions. |
| 16 | `fact_siem_alert` | 3,754 | Alert | Correlate `siem_alerts.json` with network flows and keep the match status, including unmatched alerts. |
| 17 | `fact_rejected_record` | 11,926 | Rejected input record | `warehouse_load` writes 11,313 batch rejects from silver. The consumer adds 613 stream rejects with their reasons. |
| 18 | `stream_activity` | 8,961 | Accepted stream event | The loader creates the table. The consumer validates and deduplicates replayed events and records Kafka partitions and offsets. |

### Warehouse aggregates

During `warehouse_load`, [aggregates.py](../../M2/kestrel_m2/warehouse/aggregates.py) rebuilds
counts for the dates in the batch. The dashboard adds stream quality data later.

| # | Table | Rows | Grain | Source and transformation |
|---:|---|---:|---|---|
| 19 | `agent_daily_behaviour` | 805 | Day and agent version | Count sessions by start day, tool calls and flows by event day, and their violations from the corresponding facts. |
| 20 | `tenant_risk_metrics` | 265 | Day and tenant | Join `fact_session` to distinct sessions with tool or egress violations. Count each affected session once. |
| 21 | `policy_violation_metrics` | 360 | Day and policy version | Aggregate tool calls and network flows with known applied policies and count their violations. |
| 22 | `data_quality_metrics` | 600 | Day, batch file and event type | Combine silver records and batch rejects to count received, rejected and accepted late records. |

## M2 analytics

Spark reads warehouse tables over JDBC and curated activity from partitioned Parquet.
The [analytics runner](../../M2/kestrel_m2/analytics/run.py) writes results with `persist_all()`
using the [analytics schema](../../M2/kestrel_m2/analytics/schema.sql).

The task `stream_analytics.spark_analyses` runs A01–A05 with the
[DataFrame API](../../M2/kestrel_m2/analytics/dataframe_analyses.py) and A06–A09 with
[Spark SQL](../../M2/kestrel_m2/analytics/sql_analyses.py). The next task, `metrics`, runs
A10 and [computes the final metrics](../../M2/kestrel_m2/analytics/metrics.py).

| # | Table | Rows | Grain | Source and transformation |
|---:|---|---:|---|---|
| 23 | `analytics_a01_daily_sessions_violations` | 805 | Day and agent version | Join tool attempts from curated Parquet to `fact_session` and `dim_agent` for session counts and policy violation rates. |
| 24 | `analytics_a02_duration_by_agent_type_hour` | 20 | Agent type and hour band | Join terminal sessions to `dim_agent` and `dim_time` for approximate p50 and p95 duration. |
| 25 | `analytics_a03_tokens_cost_turns` | 21 | Agent version and tenant | Summarize turns, token distributions and cost from `fact_prompt_turn`. |
| 26 | `analytics_a04_escalation_chain` | 20,519 | Violation step in a session | Order tool violations, egress violations and sandbox denials by time and compute gaps between steps. |
| 27 | `analytics_a05_quality_by_event_type` | 7 | Activity event type | Combine curated Parquet, session completeness and activity rejects identified through `dim_source_file`. |
| 28 | `analytics_a06_top_agents_p95` | 5 | Ranked agent | Rank agents by p95 session duration from `fact_session` and attach names from `dim_agent`. |
| 29 | `analytics_a07_tool_category_rates` | 7 | Tool category | Join `fact_tool_call` to `dim_tool` by tool and version to rank failure and denial rates. |
| 30 | `analytics_a08_week_over_week_violations` | 142 | Week and agent version | Group `fact_tool_call` by week and compare policy violation rates with the previous week. |
| 31 | `analytics_a09_attempts_before_terminal` | 20 | Ranked session | Join tool attempts to session end times and select the 20 sessions with the most attempts before termination. |
| 32 | `analytics_a10_detection_by_tenant_agent_type` | 14 | Tenant and agent type, plus overall | Apply R1–R3 to the session and event facts first. Join held-out `incident_labels.csv` only for scoring precision and recall. |
| 33 | `analytics_metrics` | 31 | Metric value | Combine warehouse data, detection scores and silver model prices for the 11 metric families, including denominators and calculation policies. |

## M3 dashboard

The `dashboard_prep` task [creates and refreshes](../kestrel_m3/pipeline/dashboard_prep.py)
the five materialized views defined in [dashboard.sql](../kestrel_m3/pipeline/sql/dashboard.sql).
PostgreSQL stores the results so Streamlit and MCP can read them without repeating the joins.

| # | Materialized view | Rows | Grain | Source and transformation |
|---:|---|---:|---|---|
| 34 | `dash_session` | 100,000 | Session | Join sessions to agents, prompt turns, tool calls, tool categories, flows, sandbox decisions and SIEM matches for cost, drift and R1–R3 flags. |
| 35 | `dash_violation` | 20,519 | Violation event | Combine violating tool calls, violating network flows and denied sandbox decisions directly from the facts. |
| 36 | `dash_quality_daily` | 610 | Day, file and event type | Enrich `data_quality_metrics` with file and date dimensions, then add accepted and rejected stream counts. |
| 37 | `dash_reject` | 3,796 | Day, file, event type, reason, tenant and agent version | Join `fact_rejected_record` to `dim_source_file` and count records in each group. |
| 38 | `dash_stream` | 240 | Day, event type, outcome, tenant and agent version | Group `stream_activity` and rejects from `stream_events.json` by accepted outcome or rejection reason. |

For example, `dash_reject` has **3,796 groups** covering **11,926 rejected records**.
Sum its `records` column to recover the rejection count. Counting its rows measures how many
distinct groups appear in the dashboard.
