# M2 data dictionary: additions through Phase 1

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
| Ground truth | IncidentLabel model exists; labels are not loaded or used for rules in Phase 1 |

M2 Phase 1 canonical output contains 1,154,989 rows; rejected output contains
12,916 records. Source counts and enum counts are recorded in the generated
`output/reconciliation.csv` and `output/contracts_report.json`. These replace
Phase 0's historical counts for subsequent M2 work. The full explanation and
M1 comparison are in [contracts.md](contracts.md#4-demonstrated-results).
