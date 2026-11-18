# M2 data dictionary: additions through Phase 2

M1's field definitions and source conventions remain in
[the M1 dictionary](../../M1/docs/data_dictionary.md). This document records M2
changes rather than duplicating them.

| Area | M2 policy |
|---|---|
| Warehouse grain and natural keys | [Phase 0 interfaces](interfaces.md#2-warehouse-names-and-keys); keys are enforced by DDL and matching warehouse-frame schemas |
| Record ingress | Pydantic shape validation before M1 repairs; nested policy/SIEM data validated before flattening |
| Zone boundaries | Exact declared columns/types, no Pandera coercion; explicit reference frames for FKs |
| Timezones | Reuse M1 source-specific normalization to UTC; no source clock convention changes |
| Freshness | Fixed as-of 2026-04-01 UTC; newest activity must be within seven days and not after as-of |
| Nullable tokens/prices | Missing is unknown, never zero; M1 null policy remains |
| Tool finish before event | Newly quarantined as SCHEMA_VIOLATION; 1,603 rows formerly accepted/flagged in M1 |
| Other M1 repairs/flags | Retained, including sign/status/alias repairs, nullable retries, explicitly flagged metadata region and unknown policy profile |
| Deduplication | M1 declared natural keys/earliest ingest rule retained; duplicates that survive to curated validation fail uniqueness, with both copies quarantined |
| Reject priority | Same closed eleven-value enum and order as M1; one reason per record |
| Provenance | Original source file/line/record identifier and original payload retained, including nested objects/raw log text |
| Quarantine and halt | [Contracts](contracts.md#3-one-reason-original-payload-and-quarantine-or-halt); row failures quarantine, structural/freshness/>5% invalid failures halt |
| Output timestamp encoding | Silver retains UTC nanoseconds; Spark-compatible canonical Parquet uses lossless UTC microseconds; no truncation |
| Streaming privacy | Shared StreamEvent hook rejects free-text stated_goal and unknown prompt/response fields; actual publication/consumer implementation is Phase 5 |
| Ground truth | IncidentLabel contract exists; label file metadata is catalogued, but labels are not loaded into warehouse facts or rules |

M2 Phase 1 canonical output contains 1,154,989 rows; rejected output contains
12,916 records. Source counts and enum counts are recorded in the generated
`output/reconciliation.csv` and `output/contracts_report.json`. These replace
Phase 0's historical counts for subsequent M2 work. The full explanation and
M1 comparison are in [contracts.md](contracts.md#4-demonstrated-results).


Phase 2 field definitions and population policies are in [model.md](model.md).

| Warehouse addition | Meaning / null policy |
|---|---|
| `agent_sk`, `source_file_id` | Persistent PostgreSQL identity by agent/release or path/hash; replay preserves IDs |
| `dim_policy.valid_from`, `valid_to` | Resolved effective interval, end exclusive; original declared windows retained in source |
| `policy_version_applied` | Version effective at each fact timestamp, including correlated alerts; unknown profile remains null |
| `date_key`, `time_key` | UTC yyyymmdd / hhmm; undated records use date 0 and null time; calendar includes actual Jan 30 events |
| `event_count`, `llm_turn_count`, `tool_attempts`, `late_event_count` | Accepted activity counts per session; tool attempts include retries |
| `trace_complete` | At least one LLM turn and contiguous sequence starting at 1; terminal presence is represented separately |
| `terminal_event_id`, sequence/ingestion columns | Earliest terminal evidence and original source ordering/arrival, not inferred completion |
| `task_category`, `task_description` | Original category retained; absent source description stays null |
| `sequence_number`, `ingest_time_utc`, `lateness_s`, `is_late` | Original prompt/tool ordering and accepted lateness; batch retains late rows |
| `src_ip`, alert source/destination fields, `match_status` | Correlation evidence; unmatched alerts keep null linkage |
| Text arrays | Filesystem scopes, expected tool categories, injection indicators; missing stays null where optional |
| `fact_rejected_record.record_id` | Original raw identifier, or empty string for absent ID; source_record_id then uses line:<line> |
| `raw_payload`, `reason` | Original raw JSONB / closed rejection ENUM; unknown entity IDs retained without forced dimension matches |
| `known_policy_tool_call_count` | Tool evaluations with a nonnull policy violation flag; unknown policy is not counted as safe |
| Quality received/rejected/late | Original record grain across nine processed sources; reference/undated records use date 0 |
| `dim_source_file.run_id`, `ingested_at` | First-seen manifest hash / UTC ingestion timestamp, retained on conflict |

Phase 2's seven fact counts are 100,000 sessions, 409,085 prompt turns, 318,413
tool calls, 42,308 network flows, 183,477 audit decisions, 3,754 alerts, and 12,916
rejected records. Summed session event_count plus the three non-activity event
facts equals 1,154,989 accepted canonical events. Original intake across nine
batch sources is 1,167,964, including 59 accepted reference records.
