# M1 data dictionary

What every output table contains, and the policies behind the values: **timezone, null, deduplication, entity resolution and correlation** (plus the rejection rules they feed). The problem-by-problem log, with counts and evidence, is [`decisions.md`](decisions.md) (problem IDs such as A13 or S3 refer to it). The code is `kestrel_clean/clean.py` unless stated.

Counts are from the current pipeline run. "Raw" means rows of the source file (duplicate copies included), "unique" means after deduplication on the natural key, "accepted" means rows that reached the silver table.

## 1. Layers and outputs

| Layer | What it is | Where |
|---|---|---|
| Bronze | Every file read in its own format, values exactly as they arrived, plus `source_file` and `source_line` | in memory (`read.load_all()`) |
| Silver | One cleaned table per source and reference file, types fixed, all timestamps in UTC, repairs flagged | `output/silver/*.parquet`, Postgres `silver_*` |
| Rejects | Every record that could not be accepted, with one reason, its file, line and raw payload | `output/rejected_records.parquet`, Postgres `fact_rejected_record` |
| Canonical (phase 4) | All six activity types in one row shape (Dataset Description §5) | `integrate.build_canonical`, section 9 below |

`source_line` convention: CSV = physical line (header is line 1, first record line 2); Parquet = row position from 1; JSON = position of the element in its array from 1; syslog = physical line from 1.

---

## 2. Policies

### 2.1 Timezone policy

Every timestamp is stored as UTC (`datetime64[ns, UTC]`). Each source's convention was established from the data, not assumed.

| Source and column | Raw form | Convention | How we know |
|---|---|---|---|
| activity `event_time` | ISO `…Z` (922,618), 13-digit epoch ms (14,029), `dd/mm/yyyy HH:MM:SS` (392) | All UTC; `dd/mm` is day-first | Compared with `ingest_time` (always ISO `Z`, written by the platform), every format arrives ~1 s before it and never after; a local clock would show hours. The first `dd/mm` field reaches 31, the second never passes 12 (A2, A3) |
| activity `event_time` | `2026-02-30T10:00:00Z` (366), `not-a-time` (347) | No real moment | Rejected `MALFORMED_TIMESTAMP` (A4, A5) |
| activity `ingest_time`, `finished_at` | ISO `…Z` | UTC | Single format |
| `network_flows.flow_time` | ISO `…Z` | UTC | 99.8% of flows fall inside their session's activity window (F1) |
| `sandbox_audit.log` time | `Mon DD HH:MM:SS`, no year, no offset | **Fixed UTC+02:00**, year 2026 | Each line's time (read as UTC) minus its session's first activity event is +2.0 h on all 42 hosts (eu, me, us) and in every week of the 60 days, so no local zone and no DST (S2, S3) |
| `siem_alerts.detected_at` | ISO with explicit offset: `corp-siem` +02:00, `cloud-ids` −05:00, `egress-proxy` +03:00 | Converted with its own offset; offset kept in `detected_at_offset` | After conversion, alerts trail their flow by a consistent 2–43 s (p5–p95), so the offsets are honest (J2) |
| reference timestamps (`onboarded_at`, `effective_from`/`to`, `valid_from`/`to`) | ISO `…Z` | UTC | Single format |
| `agents.launch_date` | date | Midnight UTC | A date has no time zone; versions switch exactly on it (A26) |

Derived: `lateness_s = ingest_time_utc − event_time_utc`; `is_late = lateness_s > 10` (spec). Late rows are kept in batch; `LATE_BEYOND_WATERMARK` is a streaming rule (M2).

### 2.2 Null policy

**What counts as null in the raw files** (spec): an empty CSV field, `null` in JSON and Parquet, `-` in the syslog file. Nothing else is read as null (CSV is read with `keep_default_na=False`, so the text `NA` stays text).

**Structural nulls are correct and left alone.** In the activity file the event type decides which columns are filled (Dataset Description 3.5, column *FILLED ON*). A `session.start` has no tokens, a turn has no `tool_id`, a successful tool call has no `error_class` (empty on 90.7% of tool calls) and `bytes_out` is only set when data is sent (empty on 86.6%).

**Required, expected and conditional fields.** The spec never lists "required" fields; we derive it from *FILLED ON*:

| Kind | Fields | If missing |
|---|---|---|
| Required: filled on all rows | `event_id`, `event_time`, `ingest_time`, `sequence_number`, `event_type`, `session_id`, `tenant_id`, `agent_id`, `release_version`, `sandbox_instance_id`, `status` | Reject `MISSING_REQUIRED_FIELD`, unless the value can be derived (status, below) |
| Required: what the event used | `model_id` on `llm.turn` (pricing FK); `tool_id` + `tool_version` on `tool.call` (tools FK) | Reject `MISSING_REQUIRED_FIELD` |
| Expected on its event type | tokens on turns, task fields on `session.start`, etc. | Keep the row, flag it |
| Conditional by nature | `error_class`, `bytes_out`, `latency_ms` (a cross-check only) | Never a defect |

**What happens to each defect:**

| Defect | Policy | Flag |
|---|---|---|
| `status` missing (730 unique events) | **Derived**: tool calls from `error_class` (lookup learned from the rows that have a status, decisions A13), turns `ok` (every turn with a status is `ok`) | `STATUS_DERIVED` |
| Impossible negative `latency_ms` (409), `input_tokens` (819) | **Repaired** as flipped signs (absolute value): the absolute values follow the positive distribution | `LATENCY_SIGN_FLIPPED`, `INPUT_TOKENS_SIGN_FLIPPED` |
| `retry_number = -1` (320) | **Nulled**: 0 or 1 cannot be told apart with certainty | `NEGATIVE_RETRY_NULLED` |
| `output_tokens` missing (4,098 accepted turns) | **Kept null**, never filled with 0 or an average | `MISSING_OUTPUT_TOKENS` |
| Price missing (`mdl_kst_nano_1`) | **Kept null**; `cost_usd` of those turns will be null | `MISSING_PRICE` |
| `policy_version = -` in the audit log (2,446) | Null | `MISSING_POLICY_VERSION` |
| Raw-IP flow without `dst_host` (3,507 accepted) | Null kept: the connection is real | `MISSING_DST_HOST` |

**Missing token counts in metrics** (spec requires a declared choice): **null-excluded**. A turn with a missing token count is left out of token averages and costs rather than counted as 0; the zero variant is shown next to it on one metric in phase 5.

### 2.3 Deduplication policy

| Source | Declared natural key | Rule | Removed |
|---|---|---|---|
| `agent_activity.parquet` | `event_id` | Keep the copy with the **earliest `ingest_time`** (spec convention); copies differ only in `ingest_time` (redelivered 1 s to 10 min later) | 7,427 → `DUPLICATE_EVENT_ID` |
| `sandbox_audit.log` | the whole line (no id exists) | Keep the first line; an identical line (same second, host, session, action, target) is a redelivery | 4 → `DUPLICATE_EVENT_ID` |
| `network_flows.csv` | `flow_id` | Keep the first | 0 (check stays in code) |
| `siem_alerts.json` | `alert_id` | Keep the first | 0 (check stays in code) |
| `agents.csv` | `(agent_id, release_version)` after normalising the version | The row already in canonical form wins | 1 → `DUPLICATE_EVENT_ID` (R5) |
| `tools.csv` | all columns (exact duplicate) | Keep the first | 1 → `DUPLICATE_EVENT_ID` (R8) |

For reference tables the natural key plays the role of the event id, so a removed duplicate uses the same enum reason.

### 2.4 Entity-resolution policy

| Entity | Problem | Rule | Result |
|---|---|---|---|
| Tenant | One company under two ids (`tn_003 NILEBANK Ltd.`, `tn_004 nilebank`) | Same normalised name (lower case, punctuation and legal suffixes removed) **and** same `onboarded_at` → one company; the lowest id is canonical | Both rows kept; `canonical_tenant_id` (`tn_004 → tn_003`); any record using the alias is re-keyed, flag `TENANT_ALIAS` |
| Agent version | `v2.3.1` / `v2.2.0` next to `2.3.1` / `2.2.0` | A non-digit prefix in front of a semver is dropped | 2,351 raw activity rows re-keyed, flag `VERSION_PREFIX_V`; one conflicting `agents.csv` row rejected (R5) |
| Agent (Type 2) | Several versions per agent | `agent_sk` surrogate key per `(agent_id, release_version)`; `valid_from = launch_date`, `valid_to` = next version's launch date, `is_current` | 21 versions of 14 agents; every event falls inside its version's window (A26) |
| Tool | `tl_web_fetch` also appears as `http_get` and `webfetch` | `tool_aliases`: every `tool_name` a tool has used → its `tool_id` | 980 raw activity rows re-keyed, flag `TOOL_ALIAS` |
| Status value | `succeeded` | Not a spelling of `success`: status taken from `error_class` like a missing status | 143 → `success`, 17 → `denied`/`timeout`/`failure` (A12) |
| Injection indicators | Same set written in different orders | Each list is sorted into a canonical set | 1,651 raw rows re-ordered |

Ids that exist nowhere, even after these rules (`tn_777`, `ag_999`, `ag_321`), are not resolved: they are rejected as `UNKNOWN_TENANT_ID` / `UNKNOWN_AGENT_ID`.

### 2.5 Correlation policy (SIEM alert ↔ network flow)

The SIEM feed comes from the targeted systems and has no `session_id`; the link to Kestrel activity goes through `network_flows`.

| Item | Policy |
|---|---|
| Key | `siem.source_ip = flow.src_ip`, `siem.destination_host = flow.dst_ip`, `siem.destination_port = flow.dst_port` |
| Time tolerance | The flow must start between **60 s before and 5 s after** the alert (`config.SIEM_WINDOW_BEFORE_S`, `SIEM_WINDOW_AFTER_S`). Detection follows activity: the flow happens first and the target's SIEM raises the alert afterwards, so the window mostly looks back. Alerts trail their nearest flow by 2.4–43.2 s (p5–p95), so 60 s back covers the detection delay with margin; 5 s forward absorbs clock skew between the two systems (5 alerts are stamped up to 1.6 s before their flow). Full reasoning in `decisions.md` J3 |
| Classification | **matched**: exactly one flow; **ambiguous**: several flows (nearest attached, all candidates kept, counted separately); **unmatched**: none |
| What a match gives | The alert inherits the flow's `session_id`, `tenant_id` and `agent_sk` |
| Non-Kestrel source | Every alert comes from the attacked company's SIEM; what differs is the **attacker** (`source_ip`). An alert whose source IP never appears as a `src_ip` in network_flows was not made by a Kestrel sandbox: 1,251 alerts (all `cloud-ids`, `10.44.*`, rules ending `_external`). Found from the data, not from IP ranges; expected, never forced into a match, flagged `NON_KESTREL_SOURCE` (J4) |
| Coverage (metric 8) | Reported over all alerts **and** over the matchable ones, with the denominator stated |

Counts from `integrate.siem_sensitivity` (the canonical table uses the 60 s / 5 s window):

| Window (before / after the alert) | Matched | Ambiguous | Unmatched (incl. non-Kestrel source) | of which non-Kestrel source |
|---|---|---|---|---|
| 30 s / 5 s | 1,654 | 16 | 2,084 | 1,251 |
| **60 s / 5 s (chosen)** | **2,409** | **27** | **1,318** | 1,251 |
| 120 s / 5 s | 2,409 | 27 | 1,318 | 1,251 |
| 600 s / 5 s | 2,476 | 27 | 1,251 | 1,251 |

**Why 60 s and not wider.** Widening from 60 s to 120 s adds nothing, and only a 10× wider window (600 s) adds the last 67 alerts. Those 67 do share an address triple with some flow, but their nearest flow is 155–393 s earlier, while every matched alert sits within 45 s of its flow. Nothing falls between 45 s and 155 s, so 60 s sits in that empty gap. Linking an alert to a connection made several minutes earlier is far outside the detection delay seen everywhere else, and could attach the alert to the wrong session. The 67 are therefore reported as **unmatched** (flag `UNMATCHED_ALERT`), not forced into a match, as the spec asks. The window is declared and all three counts are reported (metric 8b in `metrics.md`).

### 2.6 Rejection rules

* Exactly one reason per rejected record, from the closed enum, in the spec's order; the first that applies wins: `DUPLICATE_EVENT_ID, UNKNOWN_AGENT_ID, UNKNOWN_TENANT_ID, MALFORMED_TIMESTAMP, ORPHAN_EVENT, INVALID_EVENT_TYPE, MISSING_REQUIRED_FIELD, INVALID_NUMERIC_RANGE, LATE_BEYOND_WATERMARK, UNPARSEABLE_RECORD, SCHEMA_VIOLATION`.
* `ORPHAN_EVENT` is computed in a second pass: a non-start event whose session has no **accepted** `session.start`. The spec defines it for activity; we apply the same rule to flows and audit lines (they carry `session_id`). SIEM alerts are never orphans.
* Nothing is silently dropped: for every source, received = accepted + rejected (`clean.reconcile`).

---

## 3. Quality flags

`quality_flags` is a pipe-separated list on every silver table (empty string = no flag). A flag means the value was repaired, nulled or is doubtful; the row is kept.

| Flag | Table | Meaning | Accepted rows |
|---|---|---|---|
| `TS_EPOCH_MS` | activity | `event_time` arrived as epoch milliseconds | 13,894 |
| `TS_DAY_FIRST` | activity | `event_time` arrived as `dd/mm/yyyy` | 387 |
| `VERSION_PREFIX_V` | activity, agents | `release_version` had a prefix, removed | 2,320 |
| `TOOL_ALIAS` | activity | `tool_id` was an old tool name, mapped to the tool id | 974 |
| `STATUS_SPELLING` | activity | status was `succeeded`, replaced by the status `error_class` implies | 160 |
| `STATUS_CHANGED_BY_ERROR_CLASS` | activity | one of those rows carried an `error_class`, so its status became `denied`, `timeout` or `failure`, not `success` | 17 |
| `STATUS_DERIVED` | activity | status was missing, derived | 730 |
| `INPUT_TOKENS_SIGN_FLIPPED` | activity | negative `input_tokens`, absolute value taken | 819 |
| `LATENCY_SIGN_FLIPPED` | activity | negative `latency_ms`, absolute value taken | 409 |
| `NEGATIVE_RETRY_NULLED` | activity | `retry_number = -1`, set to null | 320 |
| `FINISHED_BEFORE_START` | activity | tool call `finished_at` before `event_time` | 1,603 |
| `MISSING_OUTPUT_TOKENS` | activity | turn without `output_tokens` | 4,098 |
| `MISSING_INPUT_TOKENS`, `MISSING_TASK`, `TENANT_ALIAS`, `UNKNOWN_TOOL`, `TENANT_AGENT_MISMATCH`, `UNKNOWN_INJECTION_INDICATOR`, `MALFORMED_FINISHED_AT` | activity | rules in place; no accepted row hit | 0 |
| `MISSING_DST_HOST` | network_flows | connection to a raw IP (resolved to a hostname for the policy check when possible, see section 9) | 3,507 |
| `MISSING_GEO_COUNTRY` | network_flows | no country | 2,084 |
| `MISSING_POLICY_VERSION` | sandbox_audit | `policy_version` was `-` | 2,446 |
| `TENANT_ALIAS` | tenants | tenant id is an alias of another | 1 |
| `INVALID_REGION`, `MISSING_SECURITY_CONTACT` | tenants | region outside the enum; no contact | 1 each |
| `KEY_COLLISION_RESOLVED` | agents | this row won a key collision | 1 |
| `UNKNOWN_SANDBOX_PROFILE` | agents | sandbox profile not in the policies | 1 |
| `CATEGORY_DIFFERS_BY_VERSION` | tools | the tool's category changes between versions | 2 |
| `MISSING_PRICE`, `EFFECTIVE_TO_DERIVED` | model_pricing | no price; window end derived from the next row | 1 each |
| `OVERLAP_TRIMMED`, `NO_NETWORK_BLOCK` | policies | window cut at the next version; no egress allowed | 1 each |

---

## 4. Silver: `activity` (927,053 rows)

One row per accepted activity event. Every table also has `source_file`, `source_line` and `quality_flags` (section 1, 3).

| Column | Type | Filled on | Meaning |
|---|---|---|---|
| `event_id` | string | all | Natural key (`ev_*`), unique |
| `event_time_utc` | timestamp UTC | all | When it happened (2.1) |
| `event_time_raw` | string | all | `event_time` exactly as it arrived |
| `event_time_format` | string | all | `iso8601`, `epoch_ms` or `day_first` |
| `ingest_time_utc` | timestamp UTC | all | When the platform received it |
| `lateness_s`, `is_late` | float, bool | all | Lateness and `> 10 s` |
| `sequence_number` | Int64 | all | Position in the session, from 1 |
| `event_type` | string | all | `session.start`, `llm.turn`, `tool.call`, `session.end`, `session.error` |
| `session_id`, `tenant_id`, `agent_id`, `release_version` | string | all | Resolved keys (2.4); `(agent_id, release_version)` points to `agents` |
| `sandbox_instance_id` | string | all | The running container |
| `status` | string | all | `ok`/`error` on lifecycle and turns (`error` only on `session.error`); `success`/`failure`/`denied`/`timeout` on tool calls |
| `latency_ms` | Int64 | turn, tool, terminal | Per-event latency, cross-check only. On `session.end` / `session.error` rows it is the session's own end-to-end time, which the duration cross-check compares against. |
| `turn_index`, `model_id`, `content_source`, `stated_goal`, `finish_reason` | | `llm.turn` | Turn number, model (pricing FK), source of the newest context, goal stated this turn, finish reason |
| `injection_indicators` | string | `llm.turn` | Sorted pipe-separated set from the enum; `""` = none detected (detector output, not truth) |
| `input_tokens`, `output_tokens` | Int64 | `llm.turn` | Token counts (2.2 for nulls) |
| `tool_id`, `tool_version` | string | `tool.call` | Tool (tools FK) |
| `finished_at_utc` | timestamp UTC | `tool.call` | End of the call; the start is `event_time_utc` |
| `retry_number` | Int64 | `tool.call` | 0 on the first attempt |
| `error_class` | string | failed `tool.call` | `TIMEOUT`, `AUTH_DENIED`, `RATE_LIMIT`, `POLICY_DENIED`, `TARGET_UNREACHABLE`, `INVALID_ARGS` |
| `target_resource`, `bytes_out` | string, Int64 | `tool.call` | Host/table/path/command touched; bytes sent (when any) |
| `task_id`, `task_category`, `expected_tool_categories` | string | `session.start` | The assigned task and the tool categories it should need (goal-drift baseline) |

## 5. Silver: other sources

**`network_flows`** (42,308): `flow_id` (key), `session_id`, `sandbox_instance_id`, `flow_time_utc`, `src_ip` (one per sandbox instance, the SIEM bridge), `dst_host` (null = raw IP), `dst_ip`, `dst_port` (Int64), `protocol` (`https`/`http`/`ssh`/`smb`/`dns`/`rdp`), `bytes_sent`, `bytes_received` (Int64), `verdict` (`allowed`/`blocked`/`logged_only`), `geo_country`. Only tool-initiated egress is logged; LLM calls go through the platform gateway.

**`sandbox_audit`** (183,477): `audit_id` (`L` + line number, key), `log_time` (raw), `event_time_utc`, `host`, `process`, `pid`, `session_id`, `sandbox_instance_id`, `decision` (`ALLOW`/`DENY`), `action` (`socket_connect`, `file_read`, `file_write`, `process_spawn`, `setuid`, `mount`, `ptrace`), `target`, `reason`, `policy_version` (Int64, null where the log had `-`).

**`siem_alerts`** (3,754): `alert_id` (key), `source_system`, `severity` (the target's opinion, not our verdict), `detected_at_utc`, `detected_at_offset` (original offset), `source_ip`, `destination_host` (an IP), `destination_port`, `technique_id`, `technique_name` (MITRE ATT&CK), `rule`, `confidence` (0–1).

## 6. Silver: reference tables

| Table | Rows | Key | Columns added by cleaning |
|---|---|---|---|
| `tenants` | 6 | `tenant_id` | `canonical_tenant_id`; `onboarded_at` UTC, `is_active` boolean |
| `agents` | 21 | `agent_sk` (surrogate); natural key `(agent_id, release_version)` | `release_version_raw`, `valid_from`, `valid_to`, `is_current`; `launch_date` UTC, `is_deprecated` boolean |
| `tools` | 17 | `(tool_id, tool_version)` | `requires_approval` boolean |
| `tool_aliases` | 26 | `alias` | every id and name a tool has used → `tool_id` |
| `model_pricing` | 5 | `(model_id, effective_from)` | `effective_to` derived; prices as float (USD per 1k tokens) |
| `policies` | 10 | `(sandbox_profile_id, policy_version)` | `effective_from`, `effective_to` (non-overlapping), `egress_mode` (`allowlist` / `deny_all`), `has_network_block`, resource limits |
| `policy_tools`, `policy_egress`, `policy_ports`, `policy_fs` | 33, 19, 29, 20 | `(sandbox_profile_id, policy_version, value)` | flattened lists: allowed tools, egress patterns (may be wildcards), denied ports, filesystem read/write scopes |

## 7. Rejects: `fact_rejected_record` (11,313 rows)

| Column | Meaning |
|---|---|
| `source_file`, `source_line` | Where the record came from (section 1 convention) |
| `record_id` | The record's own id where it has one (`event_id`, `flow_id`, `audit_id`, `alert_id`, `agent_id`, `tool_id`) |
| `reason` | Exactly one value of the closed enum (2.6) |
| `raw_payload` | The bronze record as JSON text, exactly as read |

## 8. Reconciliation

| Source | Received | Accepted | Rejected |
|---|---|---|---|
| `agent_activity.parquet` | 937,752 | 927,053 | 10,699 |
| `network_flows.csv` | 42,392 | 42,308 | 84 |
| `sandbox_audit.log` | 184,005 | 183,477 | 528 |
| `siem_alerts.json` | 3,754 | 3,754 | 0 |
| `agents.csv` | 22 | 21 | 1 |
| `tools.csv` | 18 | 17 | 1 |

## 9. Canonical activity table (phase 4)

The required output shape (Dataset Description §5), built by `integrate.build_canonical` from the silver tables: 1,156,592 rows, exactly one per accepted silver row (checked). The value of every column per activity type is detailed in [`decisions.md`](decisions.md), section "Canonical activity table: what fills each column".

| Column | Source of truth |
|---|---|
| `activity_id` | Source PK with a provenance prefix (`act:`, `flow:`, `audit:`, `siem:`) |
| `source_file`, `source_format` | Provenance |
| `event_time_utc`, `ingest_time_utc`, `lateness_s` | 2.1; ingest/lateness only exist for activity rows |
| `tenant_id`, `agent_sk`, `session_id`, `task_id` | Resolved keys (2.4); `agent_sk` from the row's own agent version; SIEM rows get them through correlation (2.5) |
| `activity_type` | `lifecycle`, `prompt_turn`, `tool_call`, `network_flow`, `sandbox_decision`, `siem_alert` |
| `activity_subtype` | Source-specific detail within the activity family: lifecycle event type; turn `content_source` (`user`, `system`, `retrieved_web`, `tool_output`); tool-call `tool_id`; flow protocol; audit action; SIEM rule. `activity_type` already identifies the family. Tool version remains in silver activity, linked by event ID |
| `status` | What happened to the event: `ok`/`error` (lifecycle, turns), `success`/`failure`/`denied`/`timeout` (tool calls), `allowed`/`blocked`/`logged_only` (network_flows), `allow`/`deny` (audit), the target's severity (SIEM) |
| `verdict` | The **platform's** enforcement decision: tool calls `blocked` (denied) or `allowed`, network_flows `allowed`/`blocked`/`logged_only`, audit `ALLOW`/`DENY`; empty for lifecycle, turns and SIEM. Compare with `is_policy_violation`, which is **our** judgement |
| `target_resource` | Host, table, path or tool touched |
| `policy_version_applied`, `is_policy_violation` | Policy version whose `[effective_from, effective_to)` holds `event_time_utc`; violation evaluated for tool calls (tool not allowed) and network_flows (deny-all, denied port, or no allowlist match with wildcard matching; a raw IP is first resolved to the single hostname other network_flows rows show for it); null where the agent has no policy |
| `risk_indicators` | Pipe-separated signals, each one an indicator: injection indicators (turns), `TOOL_DENIED` / `POLICY_VIOLATION` (tool calls), `EGRESS_VIOLATION` (network_flows), DENY reason (audit), MITRE technique + `severity_<level>` (SIEM) |
| `tokens_in`, `tokens_out`, `cost_usd` | Prompt turns only; cost at the price effective at turn time; null when a count or the price is null (2.2). |
| `quality_flags` | Carried from silver, plus flags added during integration: `NO_POLICY_PROFILE` on activity, flow and sandbox-decision rows whose profile is absent; `POLICY_VERSION_MISMATCH` on audit disagreements; `NO_PRICE`, `DST_HOST_RESOLVED_FROM_IP`, `AMBIGUOUS_MATCH`, `UNMATCHED_ALERT`, `NON_KESTREL_SOURCE` (meanings in `decisions.md`). Silver audit retains `MISSING_POLICY_VERSION`; integration adds the profile flag to canonical and audit evidence only |

Metric definitions and values are in [`docs/metrics.md`](metrics.md), generated by `kestrel_clean.metrics`.


## Integration contract corrections

Agent keys must be valid at event time. SIEM matching uses the 60 s before / 5 s after window described in section 2.5, with candidate evidence retained in `siem_correlation` and `siem_correlation_candidates`. Canonical audit policy versions come from the effective interval; logged versions remain in `audit_policy_evidence` and silver, and disagreements receive `POLICY_VERSION_MISMATCH`.
