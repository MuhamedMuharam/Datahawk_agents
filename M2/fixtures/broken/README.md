# Phase 1 curated-boundary fixtures

These small Parquet files retain the complete declared M1 silver-activity schema
and nullable dtypes. The control uses 20 session starts from the synthetic pack,
with deterministic March 31 event times and physical source-line pointers.
They contain no incident labels or held-out stream events.

| File | Change | Expected result |
|---|---|---|
| valid_activity.parquet | No defect | 20 accepted |
| renamed_column.parquet | `event_type` renamed to `event_kind` | Structural halt |
| malformed_timestamps.parquet | Two raw timestamps set to `not-a-time`, derived UTC values set to NaT | 2/20 quarantined as MALFORMED_TIMESTAMP; >5% halt |
| duplicate_batch.parquet | Control batch concatenated with itself, with new physical line pointers | All 40 copies quarantined as DUPLICATE_EVENT_ID; halt |

Run a deliberately broken batch from `M2/`:

```bash
python -m kestrel_m2.run_batch --no-db --check-fixture fixtures/broken/renamed_column.parquet
```

Set `PYTHONPATH=../M1:.` for local runs. The process exits with code 2 and writes
its failure report under `output/contract_demos/<fixture>/`, with no accepted
output and no database write. These are broken tables at the curated boundary,
matching the role of Lab 4's incoming silver-shaped CSVs; raw-file admission is
covered separately by the record-model tests and the notebook.
