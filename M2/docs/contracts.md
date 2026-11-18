# Phase 1: contracts from Lab 4

The implementation follows the supplied `Lab4/01_contracts.ipynb`: record
admission with Pydantic, lazy table validation with Pandera, indexed row failures
in quarantine, and structural/freshness/excessive-error failures that halt.
Reusable code lives in `kestrel_m2/contracts/`; the demonstration is
`notebooks/01_contracts_demo.ipynb`.

## Boundaries and ownership

| Boundary | Implementation | What happens |
|---|---|---|
| File ingress | `door.read_batch`, `models.py` | Check records without replacing original values; retain source file/line |
| Raw → curated | M1 cleaners, then `zones.clean_batch` and `schemas.curated_schema` | Repair with M1, validate every cleaned source before dependent sources use it |
| Curated → canonical | M1 integration and its canonical checks | Derive policies/correlation and verify one canonical row per accepted event |
| Curated → warehouse | `schemas.warehouse_schema(table, dimensions)` plus the shared gate | Exact declared columns/types, natural keys, ranges and FKs; ready for Phase 2 loader integration |
| Kafka ingress | `door.validate_message` | Shared StreamEvent/EosRecord validation hook; no publication, deduplication or offset commits yet |

`run_batch` always validates the raw pack. It does not skip admission or zone
checks because a cached canonical file exists. M1 is imported, not copied or
modified. Warehouse DDL is applied only after the validated file path succeeds;
warehouse fact/dimension data loads remain Phase 2 work.

## 1. Pydantic: the door checks usable shape

There are models for Tenant, Agent, Tool, ModelPrice, PolicyVersion,
ActivityEvent, NetworkFlow, AuditLine, SiemAlert, IncidentLabel, StreamEvent and
EosRecord, plus SIEM envelope/destination/technique and policy network/filesystem/
resource models. Unknown fields are rejected rather than silently discarded.

As in Lab 4, lax conversion accepts an integer written as `"2"` and refuses
`"two"` or a fractional integer. Nullable fields remain null. Required nullable
keys, such as an event's status, may contain null so M1 can derive the value.
A turn requires turn_index/model_id; a tool call requires tool_id/tool_version.
EOS is a separate model and does not pretend to be a session event.

The before validators accept source timestamp text or integer epoch milliseconds
without rewriting the original payload. The existing M1 source-specific parsers
perform semantic timestamp validation and UTC normalization: activity ISO/epoch/
day-first values, explicit SIEM offsets, syslog year/fixed UTC+02 and reference
dates. Thus malformed timestamp text is diagnosed by M1 as MALFORMED_TIMESTAMP;
it is not prematurely converted to a generic Pydantic type error.

The door permits repairs M1 knows how to make: `v` version prefixes, legacy tool
names, tenant aliases, `succeeded`, derivable missing statuses, sign repairs and
nullable invalid retries. Reference categorical enums, numeric shape, identifier
patterns and nested structures are still validated. Nothing is repaired twice.

Native policy/SIEM JSON is validated before flattening. Only admitted native
records reach the M1 flatteners, using a temporary file and a mapping back to the
original array positions. The source files are never modified. Syslog uses the
M1 regex first; malformed lines retain the physical line and raw text.

For the million-row feed, admission iterates records without keeping a second
list of Pydantic model instances. Accepted frames retain the original values.
`admit` provides the lab-style accepted/rejected split for small feeds and demos.

IncidentLabel is defined for later evaluation, including its closed label enum;
Phase 1 does not load incident_labels.csv or use labels as features. Its separate
evaluation-only Pandera schema enforces unique label/session IDs when Phase 6
uses it; tests use synthetic labels only. The stream
hook rejects free-text stated_goal and unknown prompt/response fields; the future
producer must remove that text before Kafka publication.

## 2. Pandera: the table checks business rules

All fourteen M1 silver shapes have fixed declarations in `schemas.py`, with
`strict=True`, `coerce=False`, declared nullable types and natural-key uniqueness.
These declarations are code, not schemas inferred from each arriving batch.
The implementation uses DataFrameSchema to pass reference frames explicitly,
rather than the lab's notebook-global KNOWN_CUSTOMERS set.

The checks cover:

- Exact columns and dtypes, including nullable integers/booleans and UTC timestamps.
- Closed enums, positive sequence/policy identifiers, nonnegative tokens,
  latency, bytes, retries, prices and budgets; valid ports and confidence ranges.
- Composite agent/tool version references, tenant/model references, accepted
  session starts for flows and audit decisions, and versioned policy children.
- Event-specific required fields/status, terminal event at or after its start,
  and tool finished_at at or after event_time when present.
- A nonempty activity batch with its newest event between 25 March and
  1 April 2026 UTC, inclusive: Lab 4's seven-day freshness gate, with the plan's
  fixed historical as-of date. Reference dimensions are not rejected for having
  legitimately old launch/onboarding dates.

A malformed/missing UTC event timestamp has the explicit MALFORMED_TIMESTAMP
check as well as nullability checks; the shared reason selector chooses the
higher-priority reason. Missing/extra/duplicate columns, wrong dtypes and
unidentifiable row indices are batch failures. Validators never coerce or repair.
The door bounds thirteen-digit epoch milliseconds before M1 parsing, so an
out-of-range value becomes a quarantined timestamp error rather than an uncaught
pandas overflow. After row quarantine, the gate rechecks surviving rows; removing
a session start cannot leave its children accepted. The 5% denominator stays the
original batch size across these dependent checks.

M1's known INVALID_REGION is accepted only when its explicit quality flag is
present, like Lab 4's flag-aware total/courier checks. A missing sandbox profile
remains M1's declared unknown-policy condition; no policy is invented or forced
to join. This is consistent with the Phase 0 schema: dim_agent's profile text is
not a policy-version FK. Applied policy versions must resolve when supplied,
and a known policy profile requires a version in warehouse-bound facts.

Policy children are internal rows of one atomic policy record. If a flattened
child violates its contract, its original parent is quarantined and the batch
halts. Dropping an allowlist/denied-port child would silently change permissions.

Warehouse schemas cover all 18 dimension/fact/aggregate tables and three policy
bridges declared in Phase 0. Their integer, boolean, float, UTC and object/array
columns are explicit; source surrogate IDs and natural keys are preserved.
DDL constraints are mirrored, including date/time ranges and HHMM keys, validity
windows, hash shape, source lines, nonnegative counts and text-array contents.
Required FK reference frames must be supplied, not silently skipped. Rejects can
retain unknown raw agent/tenant/session strings without entity FKs. Nullable
policy versions are allowed for unknown profiles. Phase 2 must call the schema
before each load; the existing tests demonstrate a dimension FK failing.

## 3. One reason, original payload and quarantine-or-halt

Pydantic errors and Pandera failure cases map to the closed eleven-value M1 enum.
`reasons.first_reason` picks the first applicable reason in M1 priority order.
Null/invalid agent or tenant identifiers retain the corresponding UNKNOWN_* reason;
missing conditional event fields use MISSING_REQUIRED_FIELD. Detailed Pandera
checks remain in `output/contract_failures.csv`.

Each rejected row contains:

```
source_file, source_line, record_id, reason, raw_payload
```

The quarantine record_id is consistently string-or-null so malformed native IDs
cannot break Parquet serialization. Its original value/type remains in raw_payload.

Quarantine is `output/quarantine/<source>/records.jsonl`, replaced on rerun.
Original source payloads are restored after cleaning, including nested JSON and
raw audit lines; curated repairs do not overwrite the evidence. Source-line
conventions are unchanged from M1: CSV header is line 1; JSON/Parquet positions
start at 1; syslog uses physical lines.

An identifiable row failure quarantines that row. More than 5% at the validated
boundary halts; exactly 5% passes with quarantine. The runner also checks the
cumulative unrepaired invalid-record share per original source, including door
and M1 semantic failures, so pre-clean rejection cannot hide a broken feed.
M1's declared duplicate removal precedes the contract boundary and is excluded
from this cumulative invalid-content cap. This matters for the pack's one raw
duplicate among eighteen tools. Duplicates still present in curated input are
contract failures: both copies are quarantined, as in Lab 4.

Structural, freshness, reconciliation and internal policy-bundle failures halt
with exit code 2 and a failure report. No new canonical/silver output or database
write occurs before all input gates pass. A previous successful run's artifacts
are not deleted; `contracts_report.json` marks the latest run halted, and Compose
blocks dependent jobs. Fixture runs have isolated reports/quarantine under
`output/contract_demos/<fixture>/` and cannot replace real-run evidence.

## 4. Demonstrated results

Measured on the supplied pack on 18 November 2026:

| Result | M1 baseline | M2 with Phase 1 contracts |
|---|---:|---:|
| Accepted activity rows | 927,053 | 925,450 |
| Canonical rows | 1,156,592 | 1,154,989 |
| Total rejected records, all nine sources | 11,313 | 12,916 |

The difference is exactly 1,603 tool calls with finished_at before event_time.
M1 kept and flagged them; the M2 plan explicitly requires this cross-column
constraint, so Phase 1 quarantines them as SCHEMA_VIOLATION. This changes later
metric populations and must be carried into the Phase 6 comparison with M1.

The door rejects 1,492 records: 302 invalid event types, 666 records with missing
tool identifiers that also reference an unknown agent (UNKNOWN_AGENT_ID wins), and
524 unparseable audit lines. These were already rejected by M1; the earlier
boundary does not add to the baseline rejected count. Every source satisfies
received = accepted + rejected. Outputs include all validated silver frames,
Spark-compatible canonical Parquet, rejected_records.parquet, reconciliation.csv,
contract_failures.csv and contracts_report.json.

The notebook exercises the real pack, a one-row/5% quarantine, all three halted
CLI fixtures, and a warehouse FK. Automated tests also cover shape/type errors,
required conditional fields, malformed JSON, stream text exclusion/EOS, stale
and empty batches, raw-payload restoration, duplicate columns, replay-safe
quarantine and failure before publishing accepted outputs.

Only the Spark canonical copy uses lossless UTC microsecond timestamp encoding;
silver files retain nanosecond UTC types so a read-back passes the same Pandera
contracts. No truncation is permitted.

## Run and inspect

From the repository root, in the M2 environment:

```bash
PYTHONPATH=M1:M2 python -m unittest discover -s M2/tests -v
PYTHONPATH=M1:M2 python -m kestrel_m2.run_batch --no-db
PYTHONPATH=M1:M2 python -m kestrel_m2.run_batch --no-db --check-fixture M2/fixtures/broken/renamed_column.parquet
```

The final command deliberately exits 2. The three broken inputs and their
expected outcomes are listed in `fixtures/broken/README.md`. For Docker use
`docker compose up --build -d` from M2; the pipeline validates before its DDL step,
and Spark reads the resulting validated canonical copy. Actual warehouse loads,
Kafka processing and analytics remain later-phase work.

References: supplied Lab 4 notebook and Kestrel M2 plan/brief;
[Pydantic validators](https://docs.pydantic.dev/latest/concepts/validators/) and
[Pandera DataFrameSchema](https://pandera.readthedocs.io/en/stable/dataframe_schemas.html).
