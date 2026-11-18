# Phase 2 verification — 18 November 2026

Checked against the MS2 description, Kestrel Phase 2 plan and supplied Lab 5
solution. All implementation changes are under M2; M1 remains unchanged.

## Completed checks

- **33 unit tests passed** locally (Python 3.12) and in the rebuilt Docker image.
  Existing Phase 0/1 contract, fixture-exit and timestamp-loss checks still pass.
  New tests cover full calendars, canonical tenants, effective policy windows,
  record-aware catalogue counts/hashes, COPY value adaptation, and warehouse
  contract diagnostics with the shared reason enum.
- **Full PostgreSQL integration script passed**: `tests/test_idempotency.py`
  validates the real raw pack, loads all 21 tables twice in a disposable schema,
  and asserts equal counts and ordered full-row MD5 checksums for every table.
- Independent pandas/source checks passed for fact grains, token/cost totals and
  nulls, earliest-terminal session duration totals, raw intake/rejection/late
  counts, policy validity, unlinked alerts and aggregate totals.
- Agent keys survived shuffled source rows and a sequence gap. A valid dimension
  write followed by an invalid write rolled back to the exact prior 21-table
  snapshots. The disposable test schema was rolled back too.
- A temporary in-memory mutation removed the timestamp precision guard. The new
  COPY test failed as expected; the original source was never modified.
- Independent code review findings were fixed: PostgreSQL temporary-stage FK
  restriction, rejected-date calendar coverage, retained Phase 1 diagnostic file
  name, and transformation failures entering the warehouse halt path.
- **Notebook 02 passed all seven code cells** against the normal local warehouse,
  including the research-policy v2/v3 boundary join and a second full load with
  unchanged counts/checksums for all 21 tables. Executed outputs are retained.
- **`docker compose up --build -d` passed** with the final implementation:
  pipeline, kafka-init, producer, consumer and analytics exited 0; PostgreSQL,
  Kafka and Spark were healthy, and Adminer was running. The pipeline committed
  all 21 populated tables. Existing Kafka topic and Spark input checks passed;
  they remain setup checks, not Phase 5/6 implementations.

## Full-pack results

| Table | Rows |
|---|---:|
| dim_source_file | 39 (11 raw, 28 produced files) |
| dim_tenant | 5 |
| dim_agent | 21 |
| dim_tool | 17 |
| dim_policy | 10 |
| dim_date | 63 (includes Jan 30 and undated bucket) |
| dim_time | 1,440 |
| bridge_policy_tool | 33 |
| bridge_policy_egress | 19 |
| bridge_policy_denied_port | 29 |
| fact_session | 100,000 |
| fact_prompt_turn | 409,085 |
| fact_tool_call | 318,413 |
| fact_network_flow | 42,308 |
| fact_sandbox_decision | 183,477 |
| fact_siem_alert | 3,754 |
| fact_rejected_record | 12,916 |
| agent_daily_behaviour | 805 |
| tenant_risk_metrics | 265 |
| policy_violation_metrics | 360 |
| data_quality_metrics | 600 |

Session event counts sum to **925,450**, conserving accepted activity. Adding the
flow/audit/alert counts gives **1,154,989** canonical events. Quality received
counts sum to **1,167,964** original batch records; accepted reference records
contribute 59, and all **12,916** original rejects are represented.

Generated table checksums are in `output/warehouse_report.json`; executed notebook
02 retains the run-twice comparison. Catalogue counts can grow if later phases
produce additional files.

## Scope

Phase 2 verifies replay of the same immutable telemetry pack. Correcting/replacing
a different historical pack needs an explicit snapshot/deletion policy; the loader
does not silently truncate old facts. DuckDB policy flattening, storage benchmarks,
Kafka replay/consumer behaviour and Spark analyses remain their later plan phases.
