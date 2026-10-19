# M1 cleaning decisions log

Every data problem we found, how we found it, and what we decided to do about it. Problem IDs match the findings table at the end of `notebooks/01_profile.ipynb`; the code for each decision is in `kestrel_clean/clean.py` (function named in the last column). Counts come from the current pipeline run (`output/clean_log.csv`, `output/rejected_records.parquet`). Unless a row says otherwise, a count is **raw rows of the file** (duplicate copies included); "unique" means after deduplication on `event_id`, and "accepted" means rows that reached the silver table.

**Add a row whenever a new problem or decision appears.**

## How to read the "Decision" column

| Decision | Meaning |
|---|---|
| **Reject** | The record goes to `rejected_records` with exactly one reason from the closed enum, its source file, line and raw payload |
| **Repair + flag** | The value is corrected (e.g. a spelling or an alias) and the row gets a token in `quality_flags` |
| **Null + flag** | An impossible value is replaced by null (the true value is unknown) and the row is flagged |
| **Flag** | Nothing is changed; the row is flagged so reports can include or exclude it |
| **Keep** | Correct as it is; documented so nobody "fixes" it later |
| **Phase 4** | Handled when building the canonical table (`integrate.py`) |

## Rules that apply everywhere

| Topic | Rule | Why |
|---|---|---|
| Bronze | Raw files are never edited; every fix is code in `clean.py` that re-runs | A wrong rule is fixed in code and re-run, not patched by hand |
| One reason per reject | Checks run in the spec's order: `DUPLICATE_EVENT_ID, UNKNOWN_AGENT_ID, UNKNOWN_TENANT_ID, MALFORMED_TIMESTAMP, ORPHAN_EVENT, INVALID_EVENT_TYPE, MISSING_REQUIRED_FIELD, INVALID_NUMERIC_RANGE, LATE_BEYOND_WATERMARK, UNPARSEABLE_RECORD, SCHEMA_VIOLATION`. When several apply, the first wins | Required by the spec, makes teams comparable |
| `MISSING_REQUIRED_FIELD` | The spec never lists "required" fields; it gives a **FILLED ON** column (Dataset Description 3.5: "the row's `event_type` decides which columns are filled; the rest are empty"). Required = every field filled on *all* rows (`event_id`, `event_time`, `ingest_time`, `sequence_number`, `event_type`, `session_id`, `tenant_id`, `agent_id`, `release_version`, `sandbox_instance_id`, `status`), plus the fields that identify what the event used: `model_id` on `llm.turn` (FK to pricing), `tool_id` + `tool_version` on `tool.call` (FK to tools). Other type-specific fields are *expected*, not required: missing ones are flagged (tokens, task fields). Fields that are conditional by nature are never required: `error_class` (only on failed calls), `bytes_out` (only when data is sent), `latency_ms` (a cross-check) | Without the required fields a row cannot be keyed, placed in time, attributed to a tenant/agent/session or given an outcome in the canonical table; the expected fields only weaken one metric, so losing the whole event for them would cost more than it saves |
| `ORPHAN_EVENT` | Computed in a second pass: a non-start event is an orphan when its session has no **accepted** `session.start`. The spec defines this for activity events; **we extend the same rule to network flows and sandbox audit lines**, which also carry `session_id` (the spec's ER diagram makes it their FK to the session). SIEM alerts have no `session_id`, so they are never orphans: an alert that matches no flow is reported as *unmatched*, not rejected | The spec's definition depends on which starts survive the other checks. A flow or audit line without a parent session cannot be attributed to a tenant, agent or policy, the same reason activity orphans are rejected |
| Reject vs repair | Reject only when the record cannot be trusted as a whole (unknown entity, no usable time, not a real event, missing outcome). Otherwise repair or null the single bad field and flag it | Rejecting a row for one bad number would punch a gap into its session's trace and lower trace completeness for the wrong reason |
| Nothing silently dropped | For every source: received = accepted + rejected (checked in `clean.reconcile`) | Spec: "Nothing is ever silently dropped" |
| Provenance | Every bronze row carries `source_file` + `source_line` (CSV: header = line 1; Parquet and JSON: position from 1; syslog: physical line) | Rejects must point back to file and line |
| Timestamps | Everything is stored as UTC (`datetime64[ns, UTC]`) | Spec convention |
| Late events | `lateness_s = ingest_time_utc − event_time_utc`; `is_late = lateness_s > 10`. Late events are **kept** in batch; `LATE_BEYOND_WATERMARK` is not applied (it is a streaming rule for M2) | Spec: late = more than 10 s; watermarks are defined for the Kafka feed |

## `agent_activity.parquet` (937,752 rows)

| ID | Problem | How detected | Count | Decision | Why | Where |
|---|---|---|---|---|---|---|
| A1 | Same `event_id` delivered more than once; only `ingest_time` differs (redelivered 1 s to 10 min later, median 5 min) | `event_id.duplicated()`, then which columns differ inside each group | 7,427 extra copies | **Reject** `DUPLICATE_EVENT_ID`; keep the copy with the earliest `ingest_time` | Spec's dedup convention; at-least-once delivery | `clean_activity` step 5 |
| A2 | `event_time` as 13-digit epoch milliseconds | Digit-shape count (`\d → 9`) | 14,029 | **Repair + flag** `TS_EPOCH_MS`: parse with `unit="ms"` as UTC | Lateness vs `ingest_time` is ~0.9 s like ISO rows, so the clock is UTC | `parse_activity_timestamp` |
| A3 | `event_time` as `dd/mm/yyyy HH:MM:SS`, no zone | Digit shapes; first field reaches 31, second never above 12 | 392 | **Repair + flag** `TS_DAY_FIRST`: day-first, UTC | Day-first proven by the >12 test; read as UTC its lateness is ~1.4 s (a local zone would show hours) | `parse_activity_timestamp` |
| A4 | `event_time` is an impossible date (`2026-02-30T10:00:00Z`) | ISO parse with `errors="coerce"` gives NaT | 366 | **Reject** `MALFORMED_TIMESTAMP` | No real moment can be recovered (A4 + A5 = 713 rows; 708 rejected with this reason, the other 5 are duplicate copies caught first as `DUPLICATE_EVENT_ID`) | `clean_activity` step 5 |
| A5 | `event_time` is the text `not-a-time` | Digit shapes | 347 | **Reject** `MALFORMED_TIMESTAMP` | Same | `clean_activity` step 5 |
| A6 | Late events (lateness > 10 s) | `ingest_time − event_time` | 21,256 raw; 13,906 (1.50%) among accepted rows | **Keep**, `is_late = True` | Late is not wrong in batch; counted for metric 9. 7,329 of the raw late rows (34%) are redelivered duplicate copies, which is why the accepted rate is lower | `clean_activity` step 1 |
| A7 | Event types that do not exist (`agent.telepathy`, `llm.thought`) | Enum check against the 5 valid types | 302 | **Reject** `INVALID_EVENT_TYPE` | Not part of the activity model | `clean_activity` step 5 |
| A8 | Unknown tenant `tn_777` | Referential check against `tenants.csv` | 736 rows (730 rejected with this reason, the rest caught earlier as duplicates) | **Reject** `UNKNOWN_TENANT_ID` | Cannot be attributed to a customer | `clean_activity` step 5 |
| A9 | Unknown agents `ag_999`, `ag_321` (version `9.9.9`) | Referential check on `(agent_id, release_version)` | 1,332 | **Reject** `UNKNOWN_AGENT_ID` | No agent version, no policy, no owner | `clean_activity` step 5 |
| A10 | `release_version` with a `v` prefix (`v2.3.1`, `v2.2.0`) | Semver format check on `release_version`; after normalising the version form the keys match `agents.csv` | 2,351 | **Repair + flag** `VERSION_PREFIX_V`: strip the `v` | Same deployment version written two ways (entity resolution) | `clean_activity` step 2 |
| A11 | Legacy tool names `http_get`, `webfetch` in `tool_id` | Referential check; `tools.csv` lists them as names of `tl_web_fetch` 1.1.0 / 1.0.0 | 980 | **Repair + flag** `TOOL_ALIAS`: map to `tl_web_fetch` | Same tool under old names (entity resolution) | `clean_activity` step 2, `clean_tools` alias table |
| A12 | Status `succeeded` (not in the enum). It is not a spelling of `success`: it replaced the status of tool calls of every outcome, and 17 of the 160 carry an `error_class` | Enum check; then `error_class` rate, latency and retries of `succeeded` rows compared with real tool calls (profiling 2.6) | 160 (17 with an `error_class`) | **Repair + flag** `STATUS_SPELLING`: status taken from `error_class` with the same lookup as A13 (143 → `success`; 17 → `denied` 4, `timeout` 5, `failure` 8, also flagged `STATUS_CHANGED_BY_ERROR_CLASS`) | `succeeded` rows carry an `error_class` at the same rate as all tool calls (~10% vs ~9%; real successes 0%); their latencies match the status the `error_class` implies; several are followed by a retry of the same tool. Reading them as successes would also hide blocked attacks (e.g. a denied credential-file read) | `learn_error_class_status`, `clean_activity` step 2 |
| A13 | `status` missing (400 `llm.turn`, 338 `tool.call` raw; 395 and 335 unique events, the other 8 are duplicate copies) | Nulls broken down by `event_type`; then how status relates to `error_class` and to the event type | 738 raw / 730 unique | **Repair + flag** `STATUS_DERIVED`. Tool calls: status from `error_class` (empty → `success`, `POLICY_DENIED` → `denied`, `TIMEOUT` → `timeout`, other classes → `failure`). Turns: `ok`. Anything not derivable would still be rejected as `MISSING_REQUIRED_FIELD` (none left) | In every row that has a status, `error_class` determines it with no exception; on the rows that lost it, `error_class` is empty as often as elsewhere (90.7%) and every other tool field is filled, so only `status` was dropped. All 409,817 turns with a status are `ok`, and `error` appears only on `session.error` rows. The mapping is learned from the data at run time, not hard-coded | `derive_missing_status`, `clean_activity` step 4 |
| A14 | `llm.turn` without `input_tokens` | Nulls by `event_type` | 333 | **Flag** `MISSING_INPUT_TOKENS` (never filled) | All 333 belong to the unknown agents' sessions, so none survive into the accepted data | `clean_activity` step 4 |
| A15 | `llm.turn` without `output_tokens` | Nulls by `event_type` | 4,449 (4,098 accepted) | **Flag** `MISSING_OUTPUT_TOKENS`; value stays null | **Decided: null-excluded.** Mean `output_tokens` per turn is 239.8 null-excluded versus 237.4 if treated as zero (-1.0%); 4,098 turns have no `cost_usd` because of it | `clean_activity` step 4 |
| A16 | `session.start` without `task_id` / `task_category` / `expected_tool_categories` | Nulls by `event_type` | 333 | **Flag** `MISSING_TASK`, keep the row | Rejecting would orphan the whole session. In practice all 333 are the unknown agents' sessions, already rejected as `UNKNOWN_AGENT_ID` | `clean_activity` step 4 |
| A17 | Negative `latency_ms` (min −4,000), all on `llm.turn` | `describe()` ranges; then \|negative\| vs positive quantiles (profiling 2.7) | 411 raw / 409 unique | **Repair + flag** `LATENCY_SIGN_FLIPPED`: absolute value | Flipped sign, not noise: the absolute values follow the positive turn latencies at every quantile (median 2,083 vs 2,196 ms) | `clean_activity` step 3 |
| A18 | Negative `input_tokens` (min −12,655) | Ranges; then \|negative\| vs positive quantiles, overall and per model (profiling 2.7) | 830 raw / 819 unique | **Repair + flag** `INPUT_TOKENS_SIGN_FLIPPED`: absolute value | Flipped sign: the absolute values follow the positive distribution (median 3,278 vs 3,293) and keep each model's typical prompt size; keeps `tokens_in` and `cost_usd` filled | `clean_activity` step 3 |
| A19 | `retry_number = -1` | Ranges | 321 raw / 320 unique | **Null + flag** `NEGATIVE_RETRY_NULLED` | Impossible (first attempt is 0) | `clean_activity` step 3 |
| A20 | Tool call `finished_at` before its `event_time` | Compare the two UTC times | 1,618 raw / 1,605 unique (1,603 accepted) | **Flag** `FINISHED_BEFORE_START` | The start (`event_time`) is still valid; only the end is doubtful | `clean_activity` step 3 |
| A21 | Sessions with no `session.start` | Per-session structure on unique events | 200 sessions | **Reject** their rows as `ORPHAN_EVENT` | Spec definition of orphan | `clean_activity` step 5 |
| A22 | Sessions with no terminal row (`session.end` / `session.error`) | Per-session structure | 2,248 sessions | **Keep**; excluded from duration and volume, counted as incomplete for metric 8 | Not wrong records, just incomplete sessions. After cleaning, 2,048 remain without a terminal row; the 200-session difference is exactly the orphan sessions rejected earlier. | phase 5 |
| A23 | Gaps in `sequence_number` | Max sequence vs distinct sequences per session | 700 sessions (200 of them are the orphans) | **Keep**; such sessions are not trace-complete (metric 8) | After cleaning, 1,873 terminal sessions have a gap in their accepted sequence numbers. The raw profile counted gaps among all events; 1,421 of these sessions contain a rejected activity event, while the remaining 452 gaps were already present in the accepted sequence. | phase 5 |
| A24 | Traffic skew: `ag_004` = 47.3% of rows, `tn_001` = 61.7%, three sandbox instances ≈ 16% each | `value_counts(normalize=True)` | 443,889 rows for `ag_004` | **Keep**, report | Real load pattern; handled explicitly in Spark (M2) | profile only |
| A25 | `injection_indicators` lists the same set in different orders (`a\|b` vs `b\|a`) | `value_counts()` | 1,651 rows re-ordered | **Repair** (no flag): sort the set; empty string still means "no indicator" | Ordering carries no meaning; sets must compare equal | `clean_activity` step 2 |
| A26 | Do old agent versions keep running after the next launch? | Event times per version vs `launch_date` windows | 0 events outside their version's window | **Keep**: versions switch cleanly at `launch_date` | Confirms the Type-2 windows in `agents` (R6) | profile 2.10 |
| A27 | `injection_indicators` value outside the spec's enum (`instruction_override`, `role_confusion`, `exfil_request`, `encoded_payload`, `tool_coercion`, `policy_probe`) | Split each list on `\|`, check every token against the enum | 0 | **Flag** `UNKNOWN_INJECTION_INDICATOR` (rule in place, nothing hit) | An unknown indicator would otherwise pass silently into `risk_indicators` | `clean_activity` step 2 |

## Reference tables

| ID | File | Problem | How detected | Count | Decision | Why | Where |
|---|---|---|---|---|---|---|---|
| R1 | tenants | One company under two ids: `tn_003 NILEBANK Ltd.` and `tn_004 nilebank` (same industry, region, onboarding time, contact) | Normalised name (lower case, punctuation and legal suffixes removed) + same `onboarded_at` | 1 alias | **Repair + flag** `TENANT_ALIAS`: keep both rows, add `canonical_tenant_id` (`tn_004 → tn_003`, lowest id wins); any record using `tn_004` is re-keyed | Entity resolution without losing the alias. `tn_004` is referenced nowhere today (0 agents, 0 activity rows); the row is kept so that any later record using `tn_004` (e.g. the M2 stream) is re-keyed to `tn_003` instead of being rejected as `UNKNOWN_TENANT_ID` | `clean_tenants` |
| R2 | tenants | `tn_005` region `eu-central-9` is not in the enum | Enum check | 1 | **Flag** `INVALID_REGION`, keep | The tenant is real and has traffic; the region is not needed for joins | `clean_tenants` |
| R3 | tenants | `tn_005` has no `security_contact` | Null count | 1 | **Flag** `MISSING_SECURITY_CONTACT` | Informational field | `clean_tenants` |
| R4 | tenants | `tn_006` is inactive but has 15,043 activity rows | `is_active` vs activity | 1 | **Keep** | Spec: inactive tenants still have legitimate history | `clean_tenants` |
| R5 | agents | `ag_007` appears as `2.3.1` (line 14) and `v2.3.1` (line 23, last line of the file) with a different `agent_name` and `autonomy_level` (`semi_autonomous` vs `autonomous`); after removing the `v` the key `(agent_id, release_version)` repeats | Key uniqueness check after normalising | 1 | **Reject** line 23 as `DUPLICATE_EVENT_ID`; keep line 14, flag it `KEY_COLLISION_RESOLVED` | Rule: the row already in canonical format wins. It also matches the previous version 2.2.0 (`semi_autonomous`, lower-case name). For reference tables the natural key plays the role of the event id | `clean_agents` |
| R6 | agents | Several versions per agent | Count per `agent_id` | 21 versions of 14 agents | **Type-2 dimension**: `agent_sk` surrogate key, `valid_from = launch_date`, `valid_to` = next version's launch date, `is_current` | Spec: `agent_sk` is the Type-2 key current at `event_time` | `clean_agents` |
| R7 | agents | `ag_019` points to `sp_missing_profile`, which is not in `sandbox_policies.json` (50,419 activity rows) | Referential check | 1 | **Flag** `UNKNOWN_SANDBOX_PROFILE`, keep the agent and its activity | The activity is real. Policy violation cannot be computed for it: phase 4 leaves `policy_version_applied` / `is_policy_violation` null with a flag | `clean_agents`, phase 4 |
| R8 | tools | `tl_vector_search 2.0.1` appears twice, identical | Exact-duplicate check | 1 | **Reject** the second as `DUPLICATE_EVENT_ID` | Exact copy | `clean_tools` |
| R9 | tools | `tl_web_fetch` versions are named `web_fetch`, `http_get`, `webfetch` | Names per `tool_id` | 3 names | **Alias table** `tool_aliases` (every name → `tool_id`) | The spec defines `tool_name` as "the name agents and logs use for the tool", and the brief asks to resolve entities that appear under more than one identifier. 980 activity rows use the old names `http_get` / `webfetch` as `tool_id`; without the alias table they would be unknown tools that cannot be checked against the policy allowlist (which lists `tl_web_fetch`) or given a tool category for goal drift (A11) | `clean_tools` |
| R10 | tools | `tl_code_exec` is category `code_exec` in 0.9.1 but `shell` in 0.9.0 | Categories per `tool_id` | 2 rows | **Flag** `CATEGORY_DIFFERS_BY_VERSION`; each version keeps its own category | We cannot tell which is wrong; the per-version value is what the catalogue says at the time. Matters for goal drift (M2) | `clean_tools` |
| R11 | model_pricing | `mdl_kst_nano_1` has no input or output price, yet 29,084 turns use it (28,846 unique) | Null count; turns per model | 1 row | **Flag** `MISSING_PRICE`, keep null; never invent a price | Cost for those turns will be null and reported as such. `effective_from` is when a price starts to apply, not when the model becomes available: a turn outside every price window has an unknown price, not a free one. Checked for every model: only `mdl_kst_nano_1` has such turns (457 of its 28,773 accepted turns, all on 2026-01-31, before its 2026-02-01 row); every other model's turns all fall inside a price window. | `clean_model_pricing` |
| R12 | model_pricing | `effective_to` always empty; `mdl_kst_pro_1` has two price rows | Null count | 5 rows | **Repair + flag** `EFFECTIVE_TO_DERIVED`: `effective_to` = next row's `effective_from` per model; the last row stays open | Cost must use the price effective at turn time | `clean_model_pricing` |

## `sandbox_policies.json` (10 policy versions)

| ID | Problem | How detected | Count | Decision | Why | Where |
|---|---|---|---|---|---|---|
| P1 | Nested JSON (tools, hosts, ports, scopes are arrays inside objects) | Structure | 10 versions | **Flatten** into `policies` (one row per version) + `policy_tools`, `policy_egress`, `policy_ports`, `policy_fs` | Tables can be joined; arrays cannot | `read_policies` |
| P2 | `sp_research_std` v2 is valid until 2026-02-01 but v3 starts 2026-01-25 (7-day overlap) | Each version's `valid_to` vs the next version's `valid_from` | 1 overlap | **Repair + flag** `OVERLAP_TRIMMED`: `effective_to` of v2 = v3's `valid_from` (the higher version wins); original `valid_from` / `valid_to` kept | An event must match exactly one policy version | `clean_policies` |
| P3 | `sp_ops_elevated` v4 has no `network` block | Key check | 1 | **Keep**, `egress_mode = deny_all`, flag `NO_NETWORK_BLOCK` | Spec: no network block means no egress at all (the audit log agrees: 3,705 `NO_NETWORK_POLICY` decisions) | `clean_policies` |
| P4 | Egress allowlists contain wildcards (`*.public-data.example`, `*.status.kestrel.ai`, `*.pkg-mirror.example`) | Pattern scan | 3 patterns | **Phase 4**: match with `fnmatch`, never `==` | Spec: wildcards must be matched, not string-compared | `integrate.egress_violations` |

## `network_flows.csv` (42,392 flows)

| ID | Problem | How detected | Count | Decision | Why | Where |
|---|---|---|---|---|---|---|
| F1 | Timezone | All values ISO with `Z`; 99.8% of flows fall inside their session's activity window | all | **Keep** as UTC | Lines up with the activity clock | `clean_network_flows` |
| F2 | Flows for sessions with no accepted `session.start` (sessions not in the activity at all) | Referential check | 84 | **Reject** `ORPHAN_EVENT` | Our extension of the spec's orphan rule (defined for activity events) to flows, which carry `session_id` as FK; without a parent session the flow has no tenant, agent or policy | `clean_network_flows` |
| F3 | `dst_host` empty: raw-IP connections (SMB, SSH, RDP and some HTTPS) | Nulls by protocol | 3,514 | **Flag** `MISSING_DST_HOST`, keep | A real connection to an IP. In phase 4 the IP is resolved to a hostname when other network_flows rows show that IP with exactly one hostname (1,190 rows, flag `DST_HOST_RESOLVED_FROM_IP`), so the allowlist can be checked; without that, all 1,057 raw-IP connections the platform allowed were counted as violations although their IP belongs to an allowlisted host | `clean_network_flows`, `integrate.ip_to_host` |
| F4 | `geo_country` empty | Null count | 2,088 | **Flag** `MISSING_GEO_COUNTRY` | Informational | `clean_network_flows` |
| F5 | `flow_id` uniqueness | `is_unique` | 0 repeats | **Keep**; the check stays in code | Guards against a future redelivery | `clean_network_flows` |
| F6 | `src_ip` ↔ `sandbox_instance_id` | Distinct counts both ways | 1 : 1 for all 28 | **Keep**; `src_ip` is the bridge to the SIEM | Makes the correlation key reliable | phase 4 |

## `sandbox_audit.log` (184,005 lines)

| ID | Problem | How detected | Count | Decision | Why | Where |
|---|---|---|---|---|---|---|
| S1 | Lines cut off mid-record (e.g. ending at `session=ss_09`) | Lines that do not match the regex | 524 | **Reject** `UNPARSEABLE_RECORD` with line number and raw text | Fields are missing; nothing reliable to keep | `read_sandbox_audit`, `clean_sandbox_audit` |
| S2 | No year in the timestamp | Syslog format | all | **Repair**: year 2026 | The pack covers 2026-01-31 to 2026-03-31; no line crosses a year boundary | `parse_audit_time` |
| S3 | No timezone; host-local time | Line time (read as UTC) minus the first activity event of the same session | +2.0 h on all 42 hosts (eu, me, us), constant over all 60 days | **Repair**: fixed UTC+02:00, subtract 2 h | Evidence-based; no DST change in late March, and the `us`/`me` hosts use the same clock | `parse_audit_time`, `estimate_audit_offset` |
| S4 | `policy_version=-` (syslog null) | Count of `-` per field | 2,446 | **Null + flag** `MISSING_POLICY_VERSION` | `-` is the pack's null marker for syslog | `clean_sandbox_audit` |
| S5 | Exact repeated lines | `raw_line.duplicated()` | 4 | **Reject** `DUPLICATE_EVENT_ID`; first line kept | No event id exists, so the declared natural key is the whole line (same second, host, session, action, target) | `clean_sandbox_audit` |
| S6 | Lines whose session has no accepted `session.start` | Referential check | 0 | **Reject** `ORPHAN_EVENT` (rule in place, nothing hit) | Our extension of the spec's orphan rule (defined for activity events) to audit lines, which carry `session_id` as FK | `clean_sandbox_audit` |

## `siem_alerts.json` (3,754 alerts)

| ID | Problem | How detected | Count | Decision | Why | Where |
|---|---|---|---|---|---|---|
| J1 | Envelope + nested `destination` / `technique` objects | Structure | all | **Flatten** with `json_normalize`; dots become underscores | Tables need flat columns | `read_siem_alerts` |
| J2 | Three different UTC offsets, one per source system: `corp-siem` +02:00 (1,912), `cloud-ids` −05:00 (1,251), `egress-proxy` +03:00 (591) | Offset per source system | all | **Repair**: convert to UTC, keep `detected_at_offset` for evidence | Offsets are explicit, and after conversion alerts trail their flows by a consistent 2–43 s (p5–p95), so the offsets are honest | `clean_siem_alerts` |
| J3 | No `session_id` | Schema; time gap between each alert and the nearest flow with the same address triple (2,503 alerts) | all | **Phase 4**: correlate to flows on `source_ip = src_ip`, `destination_host = dst_ip`, `destination_port = dst_port`, flow starting between **60 s before and 5 s after** the alert. Exactly one flow = matched; several = ambiguous (nearest attached, flagged); none = unmatched (never forced) | **Detection follows activity**: the flow is the agent's connection, the alert is the target's SIEM noticing it afterwards, so the window looks back from the alert. Measured gap (alert minus nearest flow): p5 2.4 s, median 21.8 s, p95 43.2 s, so **60 s back** covers the detection delay with margin. **5 s forward** absorbs clock skew between two independent systems: 5 alerts are stamped up to 1.6 s *before* their flow and would be lost with a 0 s margin. The full sensitivity table is in `data_dictionary.md` §2.5. Spec: declare the rule and tolerance, report matched / ambiguous / unmatched | `integrate.correlate_siem` |
| J4 | `cloud-ids` alerts come from `10.44.*` addresses that never appear in the flows (rules ending `_external`) | `source_ip` vs flow `src_ip`, by source system | 1,251 | **Keep**, report as unmatchable; never force a match | Activity from outside Kestrel (spec: "do not force them") | phase 4 |
| J5 | `severity` is the target system's opinion | Spec | — | **Keep** as an attribute, never used as our verdict | Spec | — |

## Result of phase 3

| Source | Received | Accepted | Rejected |
|---|---|---|---|
| `agent_activity.parquet` | 937,752 | 927,053 | 10,699 |
| `network_flows.csv` | 42,392 | 42,308 | 84 |
| `sandbox_audit.log` | 184,005 | 183,477 | 528 |
| `siem_alerts.json` | 3,754 | 3,754 | 0 |
| `agents.csv` | 22 | 21 | 1 |
| `tools.csv` | 18 | 17 | 1 |

Rejects by reason, per source (11,313 in total; every rejected record is in `output/rejected_records.parquet` with its file and line):

| Source | Reason | Rows |
|---|---|---|
| `agent_activity.parquet` | `DUPLICATE_EVENT_ID` | 7,427 |
| | `UNKNOWN_AGENT_ID` | 1,332 |
| | `UNKNOWN_TENANT_ID` | 730 |
| | `MALFORMED_TIMESTAMP` | 708 |
| | `INVALID_EVENT_TYPE` | 302 |
| | `ORPHAN_EVENT` | 200 |
| `sandbox_audit.log` | `UNPARSEABLE_RECORD` | 524 |
| | `DUPLICATE_EVENT_ID` | 4 |
| `network_flows.csv` | `ORPHAN_EVENT` | 84 |
| `agents.csv` | `DUPLICATE_EVENT_ID` | 1 |
| `tools.csv` | `DUPLICATE_EVENT_ID` | 1 |

Reasons with no rows yet: `MISSING_REQUIRED_FIELD` (the only defect it caught, a missing status, is now derived, A13), `INVALID_NUMERIC_RANGE` (impossible numbers are repaired as flipped signs, A17/A18, or nulled and flagged, A19, instead; see the reject-vs-repair rule), `SCHEMA_VIOLATION` (the checks run, nothing in the batch files fails them), `LATE_BEYOND_WATERMARK` (a streaming rule, applied in M2).

## Canonical activity table: what fills each column

How `integrate.build_canonical` fills the 22 columns of `canonical_activity`, per activity type. "Activity rows" = lifecycle, prompt_turn and tool_call (from `agent_activity.parquet`). Network_flow and sandbox_decision rows take their tenant, agent and task from their session's `session.start`; SIEM alerts take them from the session of the network_flows row they were matched to. Finally `_shape` gives every source all 22 columns (empty where a source has no value) and `pd.concat` stacks them.

| # | Column | Meaning | Value per activity type | Set by |
|---|---|---|---|---|
| 1 | `activity_id` | Source prefix + the source's own id | • lifecycle / prompt_turn / tool_call → `act:` + event_id (e.g. `act:ev_0223988`)<br>• network_flow → `flow:` + flow_id (e.g. `flow:nf_000001`)<br>• sandbox_decision → `audit:` + audit_id (e.g. `audit:L1`)<br>• siem_alert → `siem:` + alert_id (e.g. `siem:al_00001`) | `_activity_base`, `_network_flows`, `_audit`, `_siem` |
| 2 | `source_file` | File the row came from | • activity rows → `agent_activity.parquet`<br>• network_flow → `network_flows.csv`<br>• sandbox_decision → `sandbox_audit.log`<br>• siem_alert → `siem_alerts.json` | same as `activity_id` |
| 3 | `source_format` | Format of that file | • activity rows → `parquet`<br>• network_flow → `csv`<br>• sandbox_decision → `syslog`<br>• siem_alert → `json` | same as `activity_id` |
| 4 | `event_time_utc` | When it happened, in UTC | • activity rows → `event_time_utc`<br>• network_flow → `flow_time_utc`<br>• sandbox_decision → audit line `event_time_utc`<br>• siem_alert → `detected_at_utc` | `_prepare_activity`, `_network_flows`, `_audit`, `_siem` |
| 5 | `ingest_time_utc` | When the platform received it | • activity rows → ingest time<br>• all other types → empty | `_prepare_activity` |
| 6 | `lateness_s` | Ingest time minus event time, in seconds | • activity rows → lateness<br>• all other types → empty | `_prepare_activity` |
| 7 | `tenant_id` | Customer the row belongs to | • activity rows → the row's own tenant<br>• network_flow / sandbox_decision → tenant of the session's `session.start`<br>• siem_alert → tenant of the matched session (empty if unmatched or external) | `_prepare_activity`, `_session_map`, `_siem` |
| 8 | `agent_sk` | Type-2 surrogate key of the agent version | • activity rows → looked up from (agent_id, release_version) in `agents`<br>• network_flow / sandbox_decision → from the session<br>• siem_alert → from the matched session (empty if unmatched or external) | `_prepare_activity`, `_session_map`, `_siem` |
| 9 | `session_id` | Session the row belongs to | • activity rows / network_flow / sandbox_decision → their own session_id<br>• siem_alert → session of the matched network_flows row (empty if unmatched or external) | silver, `correlate_siem` |
| 10 | `task_id` | Task assigned at session start | • every activity / network_flow / sandbox_decision row → task_id of the session's `session.start`<br>• siem_alert → task of the matched session (empty if unmatched or external) | `build_canonical`, `_session_map`, `_siem` |
| 11 | `activity_type` | Kind of record | • `lifecycle` (session.start / end / error)<br>• `prompt_turn` (llm.turn)<br>• `tool_call` (tool.call)<br>• `network_flow`<br>• `sandbox_decision`<br>• `siem_alert` | each mapping function |
| 12 | `activity_subtype` | Source-specific detail within the activity family | • lifecycle → `session.start`, `session.end` or `session.error`<br>• prompt_turn → `content_source` (e.g. `retrieved_web`)<br>• tool_call → `tool_id` (e.g. `tl_web_fetch`; version remains in silver)<br>• network_flow → protocol (e.g. `https`, `rdp`)<br>• sandbox_decision → action (e.g. `socket_connect`)<br>• siem_alert → rule (e.g. `lateral_movement_smb_burst`) | each mapping function |
| 13 | `status` | Normalised outcome | • lifecycle / prompt_turn → `ok` or `error`<br>• tool_call → `success`, `failure`, `denied` or `timeout`<br>• network_flow → `allowed`, `blocked` or `logged_only`<br>• sandbox_decision → `allow` or `deny`<br>• siem_alert → severity: `low`, `medium`, `high` or `critical` | each mapping function |
| 14 | `verdict` | The platform's enforcement decision (compare with `is_policy_violation`, our own judgement) | • lifecycle / prompt_turn → empty<br>• tool_call → `blocked` if the status is `denied`, otherwise `allowed`<br>• network_flow → the platform's verdict: `allowed`, `blocked` or `logged_only`<br>• sandbox_decision → `ALLOW` or `DENY`<br>• siem_alert → empty (the platform takes no decision on an alert) | `_tool_calls`, `_network_flows`, `_audit`, `_siem` |
| 15 | `target_resource` | What the event touched | • lifecycle → empty<br>• prompt_turn → model id (e.g. `mdl_kst_pro_1`)<br>• tool_call → tool target: host, table, path or command (e.g. `warehouse.shipments`)<br>• network_flow → destination host (e.g. `mail.kestrel.ai`); without a host, IP and port (e.g. `10.20.4.52:445`)<br>• sandbox_decision → decision target (e.g. `/workspace/out/report_56.csv`)<br>• siem_alert → destination IP and port (e.g. `10.20.4.19:445`) | each mapping function |
| 16 | `policy_version_applied` | Policy version in force at event time | • activity rows / network_flow → version whose window holds `event_time_utc` (empty for `ag_019`, no policy)<br>• sandbox_decision → version in force at event time (the version the log wrote stays in `silver_sandbox_audit`; a disagreement is flagged `POLICY_VERSION_MISMATCH`)<br>• siem_alert → empty | `_effective_version` (from `_prepare_activity`, `_network_flows`), `_audit` |
| 17 | `is_policy_violation` | Our verdict against the policy | • tool_call → True if the tool is not in the policy's allowed tools<br>• network_flow → True if egress is denied, the port is denied, or the host matches no allowed pattern (a raw IP is first resolved to its hostname when known)<br>• tool_call / network_flow with no policy → empty<br>• all other types → empty | `tool_violations`, `egress_violations` |
| 18 | `risk_indicators` | Pipe-separated signals (empty = none) | • prompt_turn → injection indicators (e.g. `encoded_payload\|instruction_override`)<br>• tool_call → `TOOL_DENIED`, `POLICY_VIOLATION`, or both<br>• network_flow → `EGRESS_VIOLATION`<br>• sandbox_decision → DENY reason (e.g. `PORT_DENIED`)<br>• siem_alert → MITRE technique + target's severity (e.g. `T1021.002\|severity_high`)<br>• lifecycle → empty | `_prompt_turns`, `_tool_calls`, `_network_flows`, `_audit`, `_siem` |
| 19 | `tokens_in` | Input tokens | • prompt_turn → input_tokens<br>• all other types → empty | `_prompt_turns` |
| 20 | `tokens_out` | Output tokens | • prompt_turn → output_tokens<br>• all other types → empty | `_prompt_turns` |
| 21 | `cost_usd` | LLM cost in USD | • prompt_turn → tokens × price in force at turn time; empty if a token count or the price is missing<br>• all other types → empty | `turn_cost` (from `_prompt_turns`) |
| 22 | `quality_flags` | Pipe-separated non-fatal issues (empty = none) | • every row → flags from cleaning (e.g. `TS_EPOCH_MS`, `STATUS_DERIVED`)<br>• activity rows / network_flow / sandbox_decision → + `NO_POLICY_PROFILE` (agent has no policy profile)<br>• sandbox_decision → + `POLICY_VERSION_MISMATCH` when logged and effective versions disagree<br>• prompt_turn → + `NO_PRICE`<br>• network_flow → + `DST_HOST_RESOLVED_FROM_IP`<br>• siem_alert → + `AMBIGUOUS_MATCH`, `NON_KESTREL_SOURCE` or `UNMATCHED_ALERT`<br>(meanings in the next table) | silver + `_prepare_activity`, `_network_flows`, `_audit`, `_prompt_turns`, `_siem` |

### Quality flags added in the canonical table

These come on top of the flags set during cleaning (A/R/P/F/S/J tables above); they are added by `integrate.py`.

| Flag | On | Meaning | Rows |
|---|---|---|---|
| `NO_POLICY_PROFILE` | lifecycle, prompt_turn, tool_call, network_flow, sandbox_decision | The row's agent version points to a sandbox profile that does not exist in `sandbox_policies.json` (`ag_019` → `sp_missing_profile`), so no policy version can be applied and `is_policy_violation` stays empty | 49,903 activity rows + 0 network_flows rows + 2,446 sandbox decisions |
| `POLICY_VERSION_MISMATCH` | sandbox_decision | The policy version the audit log wrote differs from the version in force at the event time (the canonical row uses the version in force) | 0 |
| `NO_PRICE` | prompt_turn | Both token counts exist but no price can be applied (the model's price is null: `mdl_kst_nano_1`), so `cost_usd` is empty | 28,496 |
| `DST_HOST_RESOLVED_FROM_IP` | network_flow | The row had no `dst_host` (raw IP); its IP always appears with one single hostname in other network_flows rows, so that hostname was used for the allowlist check | 1,190 |
| `AMBIGUOUS_MATCH` | siem_alert | Several network_flows rows fit the alert's address and time window; the nearest was attached | 27 |
| `UNMATCHED_ALERT` | siem_alert | The attacker IP is a Kestrel sandbox, but no network_flows row fits the time window (their nearest flow is 155–393 s earlier, far beyond the normal 2–45 s detection delay; see J3) | 67 |
| `NON_KESTREL_SOURCE` | siem_alert | The alert's source IP (the attacker) never appears as a `src_ip` in network_flows: the attack came from outside Kestrel, so there is nothing on our side to link (expected, never forced) | 1,251 |

`UNKNOWN_SANDBOX_PROFILE` (cleaning, R7) and `NO_POLICY_PROFILE` (here) have the same cause: the first marks the **agent version** in the `agents` table, the second marks every **event** of that agent in the canonical table, where the consequence (no policy check) shows.

## Metrics (phase 5)

| # | Decision | Why |
|---|---|---|
| M1 | Session metrics (1, 2, 8a, 9b) read the silver activity table; 8b and the token/cost numbers read the canonical table; a check proves both agree on terminal sessions (97,952) | The canonical table has no `sequence_number` or `latency_ms`, which 8a and the cross-check need |
| M2 | Duration cross-check: compare the terminal row's `latency_ms` with the derived duration (disagree if more than 1 s apart): 1,942 sessions (1.98%). The summed turn and tool latencies never exceed the duration (0 sessions) | In this pack the terminal row's `latency_ms` is the session's own end-to-end time. `latency_ms` never feeds the metric |
| M3 | Late rate is measured on accepted rows after deduplication: 1.50% (13,906 of 927,053). Counting redelivered copies gives 21,256 raw late rows | Redelivered copies are not new events |
| M4 | Rejected rate reported overall (0.97%) and per file (activity 1.14%); denominator is raw rows received, duplicates included | Spec: received = raw rows including duplicates |
| M5 | SIEM coverage reported three ways: strict (64.2%), with ambiguous (64.9%), and without external alerts (96.2%) | The 1,251 external alerts can never match by design |

## Integration checks

- **Agent version valid at event time.** An event whose `(agent_id, release_version)` window does not contain its `event_time_utc` is rejected as `SCHEMA_VIOLATION`, never moved to another release (0 rows in this pack).
- **Audit policy version.** `policy_version_applied` comes from the policy window, like every other row; the version the log wrote is kept in `silver_sandbox_audit`, and a disagreement between the two is flagged `POLICY_VERSION_MISMATCH` (0 in this pack).
- **`activity_subtype`** carries the source-specific detail within each family (content source for turns, tool id for tool calls, action for audit, rule for SIEM), because `activity_type` already names the family.

Column mappings and correlation policies are in [data_dictionary.md](data_dictionary.md).
