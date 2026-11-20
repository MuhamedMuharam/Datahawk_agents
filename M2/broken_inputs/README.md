# Broken inputs (Task 1: "show the pipeline failing on a deliberately broken input")

Four small silver activity files, 20 rows each, with the full silver activity column layout:
20 real `session.start` events with event times on 31 March 2026 (so the batch is fresh).
They test the table check (`contracts/tables.py`, the `Activity` schema) against the pack's
real reference tables.

| File | What is broken | Expected result |
|---|---|---|
| `valid_activity.parquet` | nothing (the control) | 20 accepted, exit code 0 |
| `renamed_column.parquet` | `event_type` renamed to `event_kind` | halt: columns changed, exit code 2 |
| `malformed_timestamps.parquet` | 2 raw times are `not-a-time` (their UTC values empty) | 2 × `MALFORMED_TIMESTAMP` = 10% > 5%: halt, exit code 2 |
| `duplicate_batch.parquet` | the same 20 events sent twice | 40 × `DUPLICATE_EVENT_ID`: halt, exit code 2 |

Run one from the repository root (Windows: `set PYTHONPATH=M1;M2` and `M2\.venv\Scripts\python`):

```bash
PYTHONPATH=M1:M2 M2/.venv/bin/python -m kestrel_m2.run_batch --check-broken-input M2/broken_inputs/renamed_column.parquet
```

Each run writes its report and quarantine to `M2/output/broken_inputs/<file name>/`, never
over the real outputs, and nothing to the database. `tests/test_contracts.py` checks all four
exit codes, and section 7 of `notebooks/01_contracts.ipynb` shows them.
