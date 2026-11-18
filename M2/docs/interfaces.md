# Phase 0 interface agreements

## 1. Rejection reasons (T1)

`kestrel_m2.contracts.reasons.RejectReason` is built directly from
`kestrel_clean.config.REJECT_REASONS`, in its original priority order:

1. DUPLICATE_EVENT_ID
2. UNKNOWN_AGENT_ID
3. UNKNOWN_TENANT_ID
4. MALFORMED_TIMESTAMP
5. ORPHAN_EVENT
6. INVALID_EVENT_TYPE
7. MISSING_REQUIRED_FIELD
8. INVALID_NUMERIC_RANGE
9. LATE_BEYOND_WATERMARK
10. UNPARSEABLE_RECORD
11. SCHEMA_VIOLATION

`first_reason(iterable_of_reasons)` chooses the earliest priority for a single
record, returns `None` for no failures and raises `ValueError` for unknown reasons.
For DataFrame masks, continue using M1's `clean.first_reason(masks, index)`.
PostgreSQL uses the same eleven-value enum. Every rejected record will carry one
reason and a source file/line pointer; no silent drops. Pydantic record models
and Pandera zone schemas are Phase 1 work.

## 2. Warehouse names and keys (T2)

DDL is in `kestrel_m2/warehouse/ddl/`, applied in filename order inside one
transaction. `config.TABLE_KEYS` declares the loaders' natural conflict targets.

| Table | Grain / natural key |
|---|---|
| dim_source_file | File version: `(path, sha256)` |
| dim_tenant | Tenant: `tenant_id` |
| dim_agent | Agent version: `(agent_id, release_version)` |
| dim_tool | Tool version: `(tool_id, tool_version)` |
| dim_policy | Policy version: `(sandbox_profile_id, policy_version)` |
| dim_date | Day: `date_key` (YYYYMMDD) |
| dim_time | Minute: `time_key` (HHMM) |
| fact_session | Session: `session_id` |
| fact_prompt_turn | LLM turn: `event_id` |
| fact_tool_call | Tool attempt: `event_id` |
| fact_network_flow | Flow: `flow_id` |
| fact_sandbox_decision | Audit line: `(source_file_id, source_line)` |
| fact_siem_alert | Alert: `alert_id` |
| fact_rejected_record | Rejection: `(source_file_id, source_line, record_id)` |
| agent_daily_behaviour | `(date_key, agent_id, release_version)` |
| tenant_risk_metrics | `(date_key, tenant_id)` |
| policy_violation_metrics | `(date_key, sandbox_profile_id, policy_version)` |
| data_quality_metrics | `(date_key, source_file_id, event_type)` |

There are 18 dimension/fact/aggregate tables (the plan's "17 tables" heading
undercounts its own list), plus three policy bridges: `bridge_policy_tool`,
`bridge_policy_egress`, `bridge_policy_denied_port`. Their keys include the policy
version and the child value. Analytics results use `analytics_` as their prefix,
with `analytics_a01_…` through `analytics_a10_…` added in Phase 6.

Facts preserve original string identifiers, the applied policy version, UTC
event time, date/time keys, catalogue surrogate and source record/line pointers.
Agent/policy validity dates are ordinary columns, with end-exclusive windows.
Unmatched SIEM facts can retain null session/agent/policy values. Rejects keep
untrusted identifiers without entity foreign keys: an unknown agent must remain
representable. A missing rejected-record ID is stored as `''`, never SQL NULL,
so the composite rejection key remains usable. Raw payload keeps its original
representation. Quarantined malformed timestamps can have a null date key.

Phase 2 fills remaining analytical attributes, loads catalogue → dimensions →
facts → aggregates, using natural-key upserts and date-partition replacement for
aggregates. Never call M1's replace-based PostgreSQL loader. The full load-twice
row-count/checksum test is Phase 2 work, separate from Phase 0's DDL test.

## 3. Curated Parquet (T3)

Target: `output/parquet/activity/event_date=YYYY-MM-DD/`, zstd compression.
The row schema is exactly M1's `integrate.CANONICAL_COLUMNS`, preserving their
types/null semantics, plus `event_date` derived from UTC `event_time_utc`.
`config.CURATED_COLUMNS` is the shared ordered column list; `event_date` is
the Hive partition key and is recovered from directory names on read.

Until Phase 4 writes that dataset, read `M1/output/canonical_activity.parquet`.
When absent, Phase 0 rebuilds M1's canonical output using M1 functions. In both
cases, the setup writes a Spark-compatible copy under `M2/output/m1/`, encoding
UTC timestamps in microseconds instead of M1's nanoseconds. Conversion fails
if any submicrosecond precision would be lost. Both Python and Spark mount the
copy at the same absolute container path. No substitute rows or sample data
are generated. This is a setup input,
not the partitioned-Parquet deliverable.

## 4. Configuration (all tracks)

`kestrel_m2/config.py` is the M2 entry point. Explicit environment variables win
over `M2/.env`; relative local paths resolve against `M2/`. Compose uses matching
defaults but supplies Docker service hostnames and mounted paths. PostgreSQL
URLs are SQLAlchemy psycopg URLs; Spark JDBC work will use the PostgreSQL JDBC
driver baked into the Spark image. Never commit a real `.env`.

Database: `DATABASE_URL` or `POSTGRES_*`. Kafka: `KAFKA_BOOTSTRAP`, topic names,
consumer group. Spark: `SPARK_REMOTE`. Paths: `KESTREL_DATA_DIR`,
`KESTREL_OUTPUT_DIR`, `M1_CANONICAL_PATH`. Host bind ports are declared in
`.env.example`. Spark server and client are both pinned to 4.0.2; its session
timezone is UTC. Kafka remains the plan's 4.4.0 image in single-node KRaft mode.

## 5. Kafka topics (T1)

| Purpose | Default topic | Partitions | Record key |
|---|---|---|---|
| Raw | kestrel.agent.events | 3 | session_id |
| Curated | kestrel.agent.events.curated | 3 | session_id |
| Rejected | kestrel.agent.events.rejected | 3 | session_id when available |

Replication factor is one for the single-broker lab stack. Group:
`datahawk-consumer`. `kafka-init` creates topics idempotently; the setup jobs
also verify the partition counts. Existing topics with wrong partition counts
fail that check rather than silently accepting a mismatched interface.

Phase 5 must validate/normalize, deduplicate persistently, quarantine with one
reason, write accepted/rejected sinks and only then commit offsets
(`enable.auto.commit=False`). It must test late startup with a fresh group for
`latest` and `earliest`. EOS goes to every partition; the consumer stops after
EOS on all assigned partitions. No raw prompt/response or free-text
`stated_goal` goes on Kafka: drop that text before publication. Only operational
metadata and detector indicators travel on these topics. Labels are evaluation
input only. None of this Phase 5 processing is claimed by the Phase 0 topic check.

## Scope and verification

Phase 0 provides setup, shared contracts and smoke checks. Later phases own
record/zone validation, data loading, storage benchmarks, catalogue content,
stream processing, the eleven metrics and ten analyses. Teammates must still
run `docker compose up --build -d` on their laptops to satisfy the plan's
cross-machine checkpoint.
