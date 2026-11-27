# M2 data dictionary

Every warehouse table with its grain, key and columns, and every M2 choice with its
justification. The table definitions are in
[`kestrel_m2/warehouse/schema.sql`](../kestrel_m2/warehouse/schema.sql); M1's field definitions
and cleaning rules are in [the M1 data dictionary](../../M1/docs/data_dictionary.md); every
decision is in [decisions.md](decisions.md).

## 1 · Conventions (true for every table)

| Topic | Rule | Why |
|---|---|---|
| Time | every timestamp is UTC; M1's source-specific parsers convert each file's format | one clock for all joins |
| Identifiers | source ids stay the original strings (`ag_004`, `tl_web_fetch`); categorical codes are never stored | the brief: stable source identifiers survive into the warehouse |
| Surrogate keys | only `agent_sk` and `source_file_id`, assigned by PostgreSQL once per natural key and never changed | a replay or a reordered input keeps the same keys |
| Missing values | unknown is `NULL`, never 0: tokens, prices, retries, a policy violation whose policy is unknown | a 0 would change sums and rates |
| Lists | PostgreSQL `text[]`, except the three policy lists, which are tables (see `dim_policy`) | one value per list, no string parsing; a list that is joined on needs its own rows |
| Unknown date | `date_key = 0` (date 1900-01-01) with `time_key` null, for records whose time could not be read | a fact keeps its date foreign key |
| Late event | `ingest_time − event_time > 10 s` (`is_late`, `lateness_s`); late events are accepted, not rejected | dataset convention |
| Duplicates | same `event_id`: the copy with the earliest `ingest_time` is kept, the others rejected as `DUPLICATE_EVENT_ID` | dataset convention |
| Lineage | every fact has `source_file_id` + `source_line` (+ `source_record_id`) pointing at the raw file and line | the brief: a pointer back to the raw source survives |

**Context columns on every fact:** `session_id`, `tenant_id` (canonical tenant), `agent_id`,
`release_version`, `agent_sk`, `sandbox_profile_id`, `policy_version_applied` (the policy version
in force at the fact's own `event_time_utc`, null if the agent's profile has no policy),
`date_key`, `time_key`, `event_time_utc`, `source_file_id`, `source_record_id`, `source_line`.

## 2 · Dimensions

| Table | One row per | Key | Columns and notes |
|---|---|---|---|
| `dim_tenant` | tenant | `tenant_id` | name, industry, plan tier, region, onboarded_at, is_active. `tn_004` is an alias of `tn_003` (M1) and is not a row |
| `dim_agent` | agent **version** | `(agent_id, release_version)`, surrogate `agent_sk` | name, type, model, tenant, sandbox profile, owner, autonomy level, max tool calls per session, launch date, deprecated; `valid_from`/`valid_to` = when this version was running (M1's Type 2 windows) |
| `dim_tool` | tool version | `(tool_id, tool_version)` | name, category, risk tier, requires approval, owner |
| `dim_policy` | policy **version** | `(sandbox_profile_id, policy_version)` | `valid_from`/`valid_to` as written in the source; `effective_from`/`effective_to` = M1's resolved, non-overlapping window (end exclusive), used by every join. They differ for `sp_research_std` v2: written to end on 1 Feb, but v3 starts on 25 Jan. Also has_network_block (false = no egress at all), egress limit, runtime and memory limits, escalation allowed, file-system read/write scopes. Built from `sandbox_policies.json` flattened in DuckDB (`beyond_tables/policies.py`), plus M1's effective window |
| `policy_allowed_tool` | allowed tool in a policy version | policy key + `tool_id` | the policy's `allowed_tools` list as rows (DuckDB `unnest`, like the two tables below); a tool call is a violation when its tool has no row for the policy version applied |
| `policy_egress_host` | allowed host in a policy version | policy key + `host` | the `egress_allowlist` as rows, for the egress-violation rate; may be a wildcard (`*.public-data.example`), matched with `LIKE`, not `=` |
| `policy_denied_port` | denied port in a policy version | policy key + `port` | the `denied_ports` list as rows (22, 23, 445, 3389, …) |
| `dim_date` | day | `date_key` (yyyymmdd) | date, year, month, day, `month_name`, `day_name`, `is_weekend` (Friday and Saturday). Every day from 31 Jan to 1 Apr 2026 and of any event outside it (the pack starts 30 Jan 23:59:28 UTC), plus `0` = unknown (names `unknown`) |
| `dim_time` | minute of the day | `time_key` (hhmm) | hour, minute, `hour_band` (00-05, 06-11, 12-17, 18-23) for the Spark analyses |
| `dim_source_file` | version of a raw file of the pack | `(path, sha256)`, surrogate `source_file_id` | the source-file catalogue: path, format, size, row count, SHA-256, `is_duplicate` (same bytes as an earlier file), first `ingested_at`. 11 rows. A changed file gets a new row; every fact points here |

## 3 · Facts

| Table | One row per | Key | Measures and notes |
|---|---|---|---|
| `fact_session` | session (from its `session.start`) | `session_id` | task, task category, expected tool categories; `started_at`, `finished_at` (earliest terminal event), `duration_s` (null if no terminal event), `terminal_status`; counts of events, LLM turns, tool attempts (retries included), late events; `trace_complete` = ≥1 turn and no gap in sequence numbers (terminal status is a separate column) |
| `fact_prompt_turn` | `llm.turn` | `event_id` | turn index, model, tokens in/out (null = unknown), `cost_usd` at the price effective at turn time, latency, finish reason, injection indicators (`text[]`), content source, stated goal, lateness |
| `fact_tool_call` | `tool.call` attempt | `event_id` | tool + version, status, error class, retry number, target, `finished_at_utc`, latency, bytes out, `is_policy_violation` (tool not in the policy version in force; null if the policy is unknown), lateness |
| `fact_network_flow` | flow | `flow_id` | source IP, destination host/IP/port, verdict, `is_egress_violation` |
| `fact_sandbox_decision` | audit line | `(source_file_id, source_line)` | action, decision (ALLOW/DENY), target. The log has no id, so the line is the key |
| `fact_siem_alert` | alert | `alert_id` | severity, technique, source IP, destination; `flow_id`/`session_id` of the matched flow (null if unmatched), `match_status` (M1's correlation window) |
| `fact_rejected_record` | rejected record | `(source_file_id, source_line, record_id)` | `reason` (enum), `raw_payload` (JSONB, the record as it arrived), event type, and whatever context could be read. `record_id` is `''` when the record had no id; ids are not foreign keys, so an unknown agent stays representable |
| `stream_activity` | event accepted from the Kafka stream (Task 4) | `event_id` | the curated stream: the activity fields normalised by M1's rules (UTC `event_time_utc`, `ingest_time_utc`, `lateness_s`, `is_late`; canonical tenant; version without `v`; derived status; `quality_flags`), the context keys of the facts (`agent_sk`, `sandbox_profile_id`, `policy_version_applied`, `date_key`, `time_key`, `source_file_id`, `source_line`) and where it was read (`kafka_partition`, `kafka_offset`). No `stated_goal`: it never goes on the stream. Its rejects are in `fact_rejected_record` with `stream_events.json`'s `source_file_id` |

Fact counts on the pack: 100,000 sessions; 409,085 turns; 320,016 tool calls; 42,308 flows;
183,477 audit decisions; 3,754 alerts; 11,313 rejected records from the batch files. Session event
counts plus the flow, audit and alert facts add up to the 1,156,592 canonical events. The stream
adds 8,961 rows to `stream_activity` and 613 rejects to `fact_rejected_record` (11,926 in total).

## 4 · Aggregates (rebuilt for every date of each load)

| Table | One row per | Counts | Population |
|---|---|---|---|
| `agent_daily_behaviour` | day × agent version | sessions, tool calls, tool calls with a known policy, violations, flows, egress violations | sessions on their start day, calls and flows on their own day; unknown-policy calls are not counted as safe |
| `tenant_risk_metrics` | day × tenant | sessions, sessions with ≥1 tool or egress violation | sessions on their start day |
| `policy_violation_metrics` | day × policy version | tool calls, violations, flows, egress violations | only events with a known applied policy |
| `data_quality_metrics` | day × raw file × event type | received, rejected, accepted-but-late | the 9 batch files at their original record grain; reference rows and unreadable times on date 0. Received = accepted + rejected |

Counts, not rates: each analysis states its own denominator.

## 5 · Choices and their justification

| Choice | Rule | Justification |
|---|---|---|
| Rejection reasons | 11 reasons, M1's priority order; a record with several problems gets the first | exactly one reason per reject; same counts as M1 |
| Door (Pydantic) | reject only an unusable shape (missing field, wrong type, unknown event type); pass dirty but fixable content to M1 | rejecting `"DELIVERED"`-style content would throw away records M1 repairs |
| Table checks (Pandera) | strict columns, types checked not coerced, ranges, unique keys, references, freshness ≤ 7 days before 2026-04-01 | rules are the business's, written once, checked on every batch |
| Quarantine or halt | a bad row is quarantined; a broken batch or >5% invalid records in a file halts | a broken source must not be loaded row by row |
| Tool finished before it started | kept with M1's flag `FINISHED_BEFORE_START` (1,603 calls) | the start time is valid, only the end is doubtful (M1 decision A20) |
| Unknown tenant region | kept with M1's flag `INVALID_REGION` | reference metadata stays usable |
| Unknown policy profile | `policy_version_applied` and the violation flag stay null (15,953 tool calls) | no policy is invented; unknown is not "allowed" |
| Missing token counts | null, excluded from sums; read as 0, metric 11 would gain +32.19 USD (3,821 turns) | a 0 would understate cost |
| Policy validity | declared dates kept; effective window used for joins | the brief: validity dates as ordinary columns; joins need non-overlapping windows |
| Loads | upsert on the natural key; aggregates delete-then-insert by date; one transaction | running twice changes nothing (run-twice test) |
| Raw text on Kafka | `stated_goal` is dropped by the producer, not hashed; the consumer's `StreamEvent` refuses a message that still has it | the brief: operational metadata and indicators only; no metric needs the text |
| Stream rules | M1's activity rules, one message at a time, with the batch's reason priority | one set of rules; `tests/test_streaming.py` compares them with M1's batch on the same records |
| Stream dedup | an `event_id` is decided once; later copies are `DUPLICATE_EVENT_ID` | the feed is in `ingest_time` order and a session stays in one partition, so the first copy is the earliest |
| Watermark | per partition: newest accepted `event_time` − 60 s; older records are `LATE_BEYOND_WATERMARK`. Late up to 60 s is accepted (`is_late` when > 10 s) | Appendix B; per partition, the result does not depend on reading speed |
| Orphans on the stream | a non-start event waits for its session's start; `ORPHAN_EVENT` once the watermark passes it, or at EOS. A late event waits 60 s of stream time from its arrival; with no start it is `ORPHAN_EVENT` (first in the priority order), else `LATE_BEYOND_WATERMARK` | a start can arrive a fraction of a second after its first turn |
| Missing status on the stream | treated as null, so M1 derives it; the rule is learned from the accepted batch data | a JSON message may leave out an empty field |
| Delivery | at-least-once: topics flushed and both tables written before the offset is committed; a message already in the warehouse is skipped | the brief: offsets committed after the write; a re-read never writes twice |
| EOS | a control record, sent to every partition, never counted as accepted or rejected | the consumer must know each partition is finished |
| Labels | `incident_labels.csv` is read once, in Task 5, to score detection rules; never a feature | held-out ground truth |
| Spark inputs | the warehouse tables over JDBC; the big activity side of A1 and A5 from the partitioned Parquet | only the warehouse has every fact with its policy version and flags; the Parquet scan shows pruning in the plan |
| Percentile function | `percentile_approx(col, array(0.5, 0.95), 10000)`, relative error 1/10,000 | Appendix A: name it and its error; it explains the 0.04% gap with M1's exact p95 |
| Skew response | `dim_agent` broadcast in A1's join on the agent key | `ag_004` makes 50.9% of tool calls; a sort-merge join puts 35.7% of the sessions in one of our 4 shuffle partitions, and 26.8% in one of 200 (Spark's default) |
| Detection rules | R1 denied `setuid`/`ptrace`; R2 an injection-indicator turn, then a tool-policy or egress violation; R3 a matched SIEM alert; declared before the labels are read, scored once (positive = `confirmed_rogue`, labelled sessions only) | the labels are truth and held out; a rule that read them would be a failed deliverable |
| Metric populations | as M1 (terminal sessions, accepted rows, late events kept); policy-violation rate over calls with a known policy; failed = `failure` or `timeout` | comparable with M1 and the reference values; each choice is in `analytics_metrics` next to the value |
| Analytics results | one `analytics_*` table per result, keyed, written in one transaction (emptied, then filled) | a rerun gives the same tables; the same checked load as the warehouse |

## 6 · Analytics tables (Task 5)

Written by `python -m kestrel_m2.analytics.run`; definitions in
[`kestrel_m2/analytics/schema.sql`](../kestrel_m2/analytics/schema.sql); how each is computed in
[analytics.md](analytics.md).

| Table | One row per | Key |
|---|---|---|
| `analytics_a01_daily_sessions_violations` | day × agent version: sessions started, their tool calls, policy-violation rate | `(date_key, agent_id, release_version)` |
| `analytics_a02_duration_by_agent_type_hour` | agent type × hour band: approx p50/p95 duration of terminal sessions | `(agent_type, hour_band)` |
| `analytics_a03_tokens_cost_turns` | agent version × tenant: turns, tokens (avg, p50, p95), cost | `(agent_id, release_version, tenant_id)` |
| `analytics_a04_escalation_chain` | violation of a session, in order, with seconds since the previous and the first | `(session_id, step)` |
| `analytics_a05_quality_by_event_type` | event type: late, rejected and trace-complete rates | `event_type` |
| `analytics_a06_top_agents_p95` | one of the five agents with the highest p95 duration | `agent_id` |
| `analytics_a07_tool_category_rates` | tool category: failure and denial rates, ranks | `category` |
| `analytics_a08_week_over_week_violations` | agent version × week: violation rate, change from the week before, rank | `(agent_id, release_version, week_start)` |
| `analytics_a09_attempts_before_terminal` | one of the 20 sessions with the most tool attempts before their terminal event | `session_id` |
| `analytics_a10_detection_by_tenant_agent_type` | tenant × agent type (and `ALL`): precision and recall of the detection rules | `(tenant_id, agent_type)` |
| `analytics_metrics` | one value of the eleven required metrics, with its denominator, population, late and null policy, and M1's value | `(metric_no, metric)` |

## 7 · The curated activity as files

`output/parquet/activity/event_date=<day>/data_0.parquet`, written by `run_batch` step 6.

| Item | Rule |
|---|---|
| Rows | one per accepted event: the canonical activity, 1,156,592 rows |
| Columns | the 22 canonical columns (M1's `CANONICAL_COLUMNS`) plus `event_date` |
| `event_date` | the UTC day of `event_time_utc`; it is the folder name, read back as a column with `hive_partitioning = true` |
| Order | sorted by `event_time_utc`, then `activity_id` |
| Format | Parquet, zstd; 61 folders, one file each; replaced on every run |

## 8 · Settings and topics

Settings come from environment variables or `M2/.env` (template: `.env.example`), read by
`kestrel_m2/config.py`: `POSTGRES_*` or `DATABASE_URL`, `KAFKA_BOOTSTRAP`, `SPARK_REMOTE`,
`KESTREL_DATA_DIR`, `KESTREL_OUTPUT_DIR`, host ports. Never commit a real `.env`.

| Kafka topic | Use | Partitions | Key | Value |
|---|---|---|---|---|
| `kestrel.agent.events` | raw replay of `stream_events.json` | 3 | `session_id` | the element as JSON without `stated_goal` (broken elements as their text); headers `source_file`, `source_line`; EOS once on each partition |
| `kestrel.agent.events.curated` | accepted, normalised events | 3 | `session_id` | the `stream_activity` event fields (ISO-8601 UTC times) + `source_file`, `source_line` |
| `kestrel.agent.events.rejected` | rejected events with one reason | 3 | `session_id` when known | `source_file`, `source_line`, `record_id`, `reason`, `raw_payload` (the message as it arrived) |

Consumer group `datahawk-consumer`, `auto.offset.reset=earliest`, `enable.auto.commit=false`;
offsets committed after the write (Task 4). Producer pace `STREAM_RATE` (messages per second,
default 50). Spark reaches Kafka at `SPARK_KAFKA_BOOTSTRAP` (`kafka:19092`, inside Docker).
