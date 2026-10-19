# Cleaning gaps: fixes and executable examples

This addendum documents the four cleaning gaps found during the requirements audit. It supplements the earlier data dictionary and decision log. The original notebook cells are preserved; a new section at the end of `02_pipeline_walkthrough.ipynb` explains and demonstrates these fixes with synthetic copies of valid records.

## 1. Validate tool/version and model references

**Before:** an activity could use a known tool with a nonexistent version, or an LLM turn could use a nonexistent model. Both were accepted without a flag.

**Now:** after alias/version normalization, `clean_activity` checks the complete `(tool_id, tool_version)` pair for tool calls and checks `model_id` against the cleaned pricing catalogue for turns. Invalid supplied references are rejected as `SCHEMA_VIOLATION`; the closed rejection enum contains no separate unknown-tool/model reason. Missing identifiers still use `MISSING_REQUIRED_FIELD`, subject to the specification's reason priority.

| Example | Result |
|---|---|
| Existing tool, version `999.999.999` absent from tools | `SCHEMA_VIOLATION` |
| `model_id = mdl_nonexistent` | `SCHEMA_VIOLATION` |
| Known `mdl_kst_nano_1` with missing prices | Accepted; price remains null under the existing `MISSING_PRICE` policy |

`clean_all` supplies the cleaned tools and pricing tables explicitly. Existing walkthrough calls remain valid: their shared `StepLog` receives these reference tables from `clean_tools` and `clean_model_pricing`. New standalone callers can pass `tools=...` and `pricing=...`; a caller without either reference source gets a clear setup error instead of silently bypassing validation.

This check establishes model identity, not whether a price window covers the event. Historical pricing coverage is handled by integration.

## 2. Validate applicable enums and byte ranges

**Before:** selected enum/range checks existed, but an invented content source or a negative outgoing byte count passed silently.

**Now:** activity cleaning checks the applicable content source, finish reason, task category, tool error class, expected tool-category list and injection-indicator set. Supplied values outside their enum are rejected as `SCHEMA_VIOLATION`. Negative `bytes_out` is rejected as `INVALID_NUMERIC_RANGE`.

| Example | Result |
|---|---|
| Turn with `content_source = invalid_source` | `SCHEMA_VIOLATION` |
| Turn with `finish_reason = invented_reason` | `SCHEMA_VIOLATION` |
| Tool call with `bytes_out = -12` | `INVALID_NUMERIC_RANGE` |
| Tenant with an unknown industry | Retained with `INVALID_INDUSTRY` |

Reference metadata follows the existing nonfatal quality-flag approach where the row can still be identified and used: tenant industry/plan, agent type/autonomy, tool category/risk and invalid boolean values are flagged. An invalid agent tool budget is nulled and flagged `INVALID_MAX_TOOL_CALLS_PER_SESSION`. Invalid supplied prices, currencies and policy numeric fields are rejected where they would make a price or policy unusable. Structurally missing optional fields remain allowed; this change does not make every event-specific null a rejection.

The previously documented sign repairs for latency/input tokens and nulling of negative retries/output tokens remain in force. Each keeps its existing quality flag.

## 3. Validate integers before conversion

**Before:** converting `dst_port = "443.5"` directly to pandas `Int64` raised `TypeError`, preventing the row from reaching rejects.

**Now:** `parse_integer` first checks whether supplied values are numeric, finite, integral and representable as signed int64. Invalid values become null only in the working frame while their validation mask drives rejection. Their original representation survives in the reject's raw payload. Required-field checks distinguish original missing values from invalid supplied numbers.

| Example flow port | Result |
|---|---|
| `"443"` | Accepted integer 443 |
| `"443.5"`, `"abc"`, `"inf"`, integer overflow | `SCHEMA_VIOLATION` |
| `"65536"`, `"0"` | `INVALID_NUMERIC_RANGE` |
| Missing | `MISSING_REQUIRED_FIELD` |

The safe conversion is used for activity counts, flow ports/bytes, SIEM destination ports, audit PID/policy version, agent budgets and policy integer fields. A malformed policy child port rejects the parent policy version so a partially valid policy cannot silently change enforcement.

Exactly one reason is still assigned using the original closed-enum priority. For example, an unknown tenant plus negative bytes receives `UNKNOWN_TENANT_ID`.

## 4. Deduplicate reference natural keys and retain rejects

**Before:** duplicate tenants and model-price points survived cleaning; policy duplicates were not resolved. A conflicting tool-key duplicate stopped the run.

**Now:** tenant, pricing and policy natural keys keep the row with the earliest source position. Every later copy, identical or conflicting, goes to rejects as `DUPLICATE_EVENT_ID`, with its unmodified source data and source location. Tool-key conflicts now use the same earliest-source-row rule. The existing agent rule still prefers an already canonical version spelling, then the earliest source position.

| Source | Natural key |
|---|---|
| tenants | `tenant_id` |
| model pricing | `(model_id, effective_from)` after timestamp normalization |
| policies | `(sandbox_profile_id, policy_version)` after integer normalization |
| tools | `(tool_id, tool_version)` |

Deduplication happens before constructing price/policy validity windows. The earliest-row rule is deterministic; it is a declared conflict-resolution policy, not a claim that an earlier conflicting value must be correct.

Nested policy children retain their parent JSON element position during reading. Only children of the accepted parent row survive cleaning, preventing rejected allowlists or ports from leaking into the winning version. Policy rejects retain the complete original nested policy object.

The reference cleaners retain their existing DataFrame/dictionary return types. Their shared `StepLog.reference_rejects` collects rejects, and `finish` includes them in the final rejects table. `reconcile` now covers all nine batch source files, including tenants, pricing and policies. Reference-key uniqueness and activity model/tool-version resolution are also checked by `silver_checks`.

## Verification

Run from the repository root:

```bash
PYTHONPATH=M1 .venv/bin/python -m unittest discover -s M1/tests -v
```

The regression suite covers invalid references, enums, negative/fractional values, nonnumeric/infinite/overflowing ports, raw-payload preservation, reason precedence, missing model prices, shared-log compatibility, reference duplicates/conflicts, and policy-child ownership.

The full pipeline is also run with outputs redirected to the gitignored temporary folder. On the supplied pack, the fixes retain 927,053 accepted activity records, 11,313 rejects and 1,156,592 canonical rows. Required metric values remain unchanged. The gaps were missing validation paths rather than new defects in those accepted records.

The newly appended notebook section contains four Markdown explanations and small executable examples, followed by the regression suite. Earlier cell sources, outputs and metadata are preserved.
