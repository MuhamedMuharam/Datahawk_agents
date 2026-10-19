# Integration gap fixes

This addendum records the integration changes after the cleaning audit. Section 11 appended to `02_pipeline_walkthrough.ipynb` demonstrates them. Earlier notebook cells are preserved as historical explanations; this document and the new cells supersede their older subtype, audit-version and SIEM-window descriptions.

## 1. Preserve source event subtypes

Canonical prompt turns now have `activity_subtype = llm.turn`, and tool calls have `activity_subtype = tool.call`. The canonical table retains its exact 22-column contract. `content_source`, `tool_id` and `tool_version` remain in cleaned `silver/activity.parquet`; resolve them by removing the `act:` prefix from canonical `activity_id` and joining to silver `event_id`.

| Original event | Previous subtype | Corrected subtype |
|---|---|---|
| llm.turn, content_source=retrieved_web | retrieved_web | llm.turn |
| tool.call, tool_id=tl_web_fetch | tl_web_fetch | tool.call |

Lifecycle, network, audit-action and SIEM-rule mappings retain their existing meanings.

## 2. Enforce agent validity at event time

The explicit `(agent_id, release_version)` must resolve to exactly one dimension record and satisfy `valid_from <= event_time < valid_to`, with null `valid_to` open-ended. The start boundary is inclusive; the end boundary is exclusive.

Example: version 1 ends March 1 and version 2 starts March 1. An event claiming version 1 on March 15 is invalid. It is not silently reassigned to version 2.

Cleaning now classifies known agent/version records outside their validity window as `SCHEMA_VIOLATION`, retaining their original payload and source pointer. Existing rejection precedence still applies: if this rejects a session.start, its dependent non-start events become `ORPHAN_EVENT` unless a higher-priority reason applies.

Integration validates the same interval and uses a many-to-one agent merge. Direct callers bypassing cleaning receive a clear error for unresolved/out-of-window versions; duplicate dimension keys cannot multiply activity records. Final canonical checks also verify the event-time validity of every non-null agent key, including inherited context. A bad inherited context fails verification rather than being exported as valid.

## 3. Derive audit policy from the validity window

Canonical audit `policy_version_applied` now always comes from the effective policy interval. The version observed in the log remains in silver and in a new evidence table.

| Logged version | Effective version | Canonical applied version | Result |
|---|---|---|---|
| 2 | 3 | 3 | `POLICY_VERSION_MISMATCH` |
| 3 | 3 | 3 | No mismatch |
| Missing | 3 | 3 | Original missing-version flag retained |
| 2 | No effective window | Null | `NO_EFFECTIVE_POLICY`; no fallback to logged 2 |

`audit_policy_evidence.parquet` contains one row per accepted audit decision: canonical/source identifiers, source position, session, UTC event time, sandbox profile, `policy_version_logged`, `policy_version_applied`, `policy_version_mismatch` and quality flags. Mismatch is true only when both versions are known and differ; an absent effective policy has its own flag.

## 4. Persist correlation evidence

`build_integration(silver)` returns the canonical table and three evidence tables. `build_canonical(silver)` remains available for earlier notebook calls and returns only the canonical table.

| Output | Grain / important fields |
|---|---|
| canonical_activity.parquet | One canonical activity row, exact required shape |
| siem_correlation.parquet | One row per alert; match status, candidate count, chosen flow/session, chosen signed delta, all candidate flow IDs and canonical activity ID |
| siem_correlation_candidates.parquet | One row per qualifying alert-flow pair; alert_id, flow_id, session_id, alert/flow UTC times, signed delta_s, selected boolean |
| audit_policy_evidence.parquet | One row per accepted audit decision, as described above |

For an ambiguous alert with candidate nf_101/session A at 3 seconds and nf_102/session B at 8 seconds, both candidates are saved and the first is marked selected. Selection uses smallest absolute time difference, breaking ties by flow_id. Ambiguous status remains visible; it is not relabelled as a unique match. Unmatched/external alerts remain in the summary and canonical table with no chosen session and no candidate rows.

The pipeline writes all evidence tables to the output directory and includes them in PostgreSQL loading and row-count checks. Database loading is wired into the existing loader; no live database execution was performed during this change. The final checks verify summary/candidate counts, one selected candidate per correlated alert, one audit-evidence row per decision, and canonical row preservation.

## 5. Use the literal symmetric SIEM window

The default rule now requires the same source IP, destination IP and destination port, with `abs(alert_time_utc - flow_time_utc) <= 60 seconds`. Both boundaries are inclusive. A flow 30 seconds after an alert now qualifies; a flow 60.001 seconds away does not. Configuration, sensitivity defaults and metric reporting use the same symmetric window. Custom before/after tolerances remain available for explicit sensitivity comparisons.

## Verification

```bash
PYTHONPATH=M1 .venv/bin/python -m unittest discover -s M1/tests -v
```

The integration tests cover source subtypes, both agent validity boundaries, rejected-start propagation, duplicate dimension prevention, audit disagreements/missing windows, symmetric time boundaries, ambiguous candidate retention, unmatched/external alerts, Parquet round trips and consistency of the metric's reported window.

On the supplied pack, the full local pipeline retains 927,053 accepted activity rows, 11,313 rejects and 1,156,592 canonical rows. Subtypes change for 409,085 prompt turns and 320,016 tool calls. The metric values are unchanged, including 2,409 uniquely matched alerts, 27 ambiguous alerts, 67 internal unmatched alerts and 1,251 external alerts. The persisted evidence contains 3,754 alert summaries, 2,463 candidate pairs and 183,477 audit decisions. Of the candidate pairs, 2,436 are selected (unique plus ambiguous alerts). No current logged/effective audit disagreements or agent-window violations were found. The 2,446 audit decisions associated with `sp_missing_profile` now also carry `NO_EFFECTIVE_POLICY`, making the existing missing-policy limitation explicit.

Temporary runs and generated data remain under gitignored `tmp/integration-fixes/`.
