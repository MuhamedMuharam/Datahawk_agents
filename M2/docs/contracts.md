# Task 1 · Contracts

The brief: a Pydantic model per record type where data enters, Pandera schemas between
zones (types, ranges, uniqueness, referential, freshness), violations to quarantine with an
enum reason, never silently dropped, and the pipeline shown failing on a broken input.

Walkthrough with real output: [notebooks/01_contracts.ipynb](../notebooks/01_contracts.ipynb).

## Where the checks sit

```
9 raw files ──read (M1)──► bronze ──DOOR──► M1 cleaning ──► silver ──TABLE CHECK──► M1 integration ──► canonical ──► warehouse
                                    records.py                       tables.py                                      warehouse/checks.py
```

| Boundary (brief's zone) | File | Checks | On failure |
|---|---|---|---|
| raw, at the file reader | `contracts/records.py` | one Pydantic model per record type | record → quarantine; changed columns → halt |
| raw → curated (silver) | `contracts/tables.py` | one Pandera schema per silver table | row → quarantine; batch rule → halt |
| curated → warehouse | `warehouse/checks.py` | one Pandera schema per warehouse table, built from the table in PostgreSQL | whole load rolls back (Task 2) |
| Kafka message (Task 4) | `contracts/records.py` | `StreamEvent`, `EosRecord` | rejected topic + `fact_rejected_record` |

`contracts/quarantine.py` holds what all of them share: the 11 reasons, `PipelineHalted`,
the 5% rule and the quarantine files.

## 1 · The door: `records.py`

- **Models:** `Tenant`, `Agent`, `Tool`, `ModelPrice`, `PolicyVersion` (with nested
  `Network`, `Filesystem`, `Resources`), `ActivityEvent`, `NetworkFlow`, `AuditLine`,
  `SiemAlert` (with `Destination`, `Technique`), `IncidentLabel`, `StreamEvent`, `EosRecord`.
- **Lax mode.** M1's CSV reader gives every value as text, so `"2"` becomes 2,
  while `"two"` or `2.5` for an integer is rejected.
- **Unknown fields fail** (`extra='forbid'`).
- **The door rejects only what nothing can fix:** a missing field, a wrong type, an unknown
  event type, a turn without `turn_index`/`model_id`, a tool call without `tool_id`/`tool_version`,
  a broken nested object.
- **Dirty but fixable content passes to M1:** `v1.2`, `succeeded`, legacy tool names, a negative
  token count, a missing status.
- **Timestamps:** only the shape is checked (text or integer epoch milliseconds). M1's parsers
  read the value in the next step, so a bad time becomes `MALFORMED_TIMESTAMP` there.
- **Nested JSON is checked in its original shape.** Policies use the `raw_policy` text M1
  keeps; alerts are re-read from `siem_alerts.json`. A rejected policy also removes its
  flattened list rows.
- **Reasons:** a record with several errors gets the highest-priority reason. A failed activity
  record that also names an unknown agent or tenant gets `UNKNOWN_AGENT_ID` /
  `UNKNOWN_TENANT_ID`, which come first in the order.
- **Changed columns:** a renamed, missing or extra column halts the whole file.

## 2 · The table check: `tables.py`

One `pa.DataFrameModel` class per silver table:
`strict = True`, `coerce = False`, validated with `lazy=True`. The lists of known ids for the
referential checks are in `KNOWN`. `check_silver_tables()`
fills it from the tables already checked, so tenants are checked before agents, agents before
activity, activity before flows and audit lines.

| Family | Rules |
|---|---|
| Schema | every column with its exact dtype; nothing extra, nothing missing |
| Validity & range | enums (event types, statuses per event type, protocols, verdicts, …); tokens, latency, bytes, retries, prices ≥ 0; ports 1–65535; confidence 0–1 |
| Uniqueness | natural key of every table (`event_id`, `(agent_id, release_version)`, …) |
| Referential | tenant, agent version, tool version and model exist; every event, flow and audit line has an accepted `session.start`; policy list rows belong to a known policy |
| Across columns | a turn has its index and model, a tool call its tool; a terminal event is not before its start; a tool call does not finish before it starts |
| Freshness | newest activity event within 7 days of 2026-04-01 (batch rule) |

**Flags:** two rules accept a row M1 kept on purpose with a flag:
an unknown tenant region (`INVALID_REGION`) and a tool call that finished before it started
(`FINISHED_BEFORE_START`, M1 decision A20; see [decisions.md](decisions.md) C11).

**Cascades:** removing a failed row can break another one. Drop a `session.start` and its
events become orphans, so `check_table()` validates the survivors again until a pass is clean.

## 3 · When a check fails: `quarantine.py`

| What failed | What happens |
|---|---|
| one row or record | quarantined with exactly one of the 11 reasons (M1's list and priority) |
| the batch (failure with index `None`: columns, dtypes, freshness, empty) | halt |
| more than 5% of a raw file invalid (door + M1 + tables, duplicates not counted) | halt |
| a policy list row or a tool alias | halt (dropping it would silently change a policy) |

- **Quarantine files:** `output/quarantine/<file>.csv`, one per raw file, with `source_file`,
  `source_line`, `record_id`, `reason`, `raw_payload` (the original record). The folder is
  replaced on every run, not appended. Pandera's own report is
  `quarantine/pandera_failure_cases.csv`.
- **A halted run** exits with code 2 and writes only the quarantine and
  `contracts_report.json` (`"status": "halted"`). No silver, canonical or database data.

## 4 · Broken inputs

`broken_inputs/` holds 20-row silver activity files.
`python -m kestrel_m2.run_batch --check-broken-input <file>` runs one through the `Activity`
table check, with the pack's real reference tables:

| File | Broken | Result |
|---|---|---|
| `valid_activity.parquet` | nothing | 20 accepted, exit 0 |
| `renamed_column.parquet` | `event_type` → `event_kind` | halt, columns changed, exit 2 |
| `malformed_timestamps.parquet` | 2 times are `not-a-time` | 2 × `MALFORMED_TIMESTAMP` = 10% > 5%, halt, exit 2 |
| `duplicate_batch.parquet` | the batch sent twice | 40 × `DUPLICATE_EVENT_ID`, halt, exit 2 |

## 5 · Results on the real pack

| | Records |
|---|---:|
| Received (9 raw files) | 1,167,964 |
| Rejected at the door | 968 (302 `INVALID_EVENT_TYPE`, 666 `UNKNOWN_AGENT_ID`) |
| Rejected by M1's cleaning | 10,345 |
| Quarantined by the table checks | 0 (M1's cleaning already handled every case) |
| **Rejected in total** | **11,313**, the same records and reasons as M1 |
| **Canonical rows** | **1,156,592**, the same as M1 |

Every file reconciles (received = accepted + rejected). No file is over 5% invalid:
`tools.csv` shows 5.6% rejected, but its one reject is a duplicate.

Checked by: the unit tests in `tests/test_contracts.py`, the executed notebook, and full
pipeline runs whose rejects, silver tables and canonical table match M1 record for record.
