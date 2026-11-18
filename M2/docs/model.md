# Phase 2 warehouse: Lab 5 applied to Kestrel

The Lab 5 solution (`01_model_and_store_solution.ipynb`) declares table grains,
separates dimensions from facts, checks that dimension joins preserve row counts,
generates a full calendar, and compares SQL results with pandas. M2 follows that
sequence in `warehouse/dims.py`, `facts.py`, `aggregates.py`, and `load.py`.
Kestrel uses PostgreSQL, UTC, versioned entities and persistent keys, rather than
the lab's example data, local calendar convention or replace-table loading.

## Grain and keys

| Table | One row per | Natural key / conflict target |
|---|---|---|
| dim_source_file | version of an input or produced file | path, sha256 |
| dim_tenant | canonical tenant | tenant_id |
| dim_agent | agent release | agent_id, release_version |
| dim_tool | tool release | tool_id, tool_version |
| dim_policy | sandbox policy version | sandbox_profile_id, policy_version |
| bridge_policy_tool | allowed tool in a policy | sandbox_profile_id, policy_version, tool_id |
| bridge_policy_egress | allowed hostname pattern in a policy | sandbox_profile_id, policy_version, host |
| bridge_policy_denied_port | denied port in a policy | sandbox_profile_id, policy_version, port |
| dim_date | UTC day, plus undated bucket | date_key |
| dim_time | minute of day, 1,440 rows | time_key |
| fact_session | session, with earliest accepted start and terminal | session_id |
| fact_prompt_turn | accepted llm.turn | event_id |
| fact_tool_call | accepted tool.call attempt, including retries | event_id |
| fact_network_flow | accepted flow | flow_id |
| fact_sandbox_decision | accepted physical audit line | source_file_id, source_line |
| fact_siem_alert | accepted alert, including unmatched alerts | alert_id |
| fact_rejected_record | original rejected source record | source_file_id, source_line, record_id |
| agent_daily_behaviour | agent release / event day | date_key, agent_id, release_version |
| tenant_risk_metrics | canonical tenant / session-start day | date_key, tenant_id |
| policy_violation_metrics | applied policy / event day | date_key, sandbox_profile_id, policy_version |
| data_quality_metrics | source file / source event type / UTC day | date_key, source_file_id, event_type |

The additive `004_warehouse_measures.sql` migration adds the sequence, ingestion,
session-count and correlation fields to existing Phase 0 databases. It preserves
existing rows. All 21 tables have strict Pandera schemas immediately before COPY.

## Entities, time and provenance

Tenant `tn_004` maps to canonical `tn_003`, leaving five tenants. Both facts and
agent dimension rows use canonical tenants. Agent identifiers and releases remain
strings. PostgreSQL allocates `agent_sk` once per natural key; each replay reads
that mapping, including after input reordering or sequence gaps. M1's row-number
keys are used only to recover the original agent/release and are remapped.
`source_file_id` is likewise persistent per `(path, sha256)`. Neither surrogate
key is updated on conflict. First-seen file `ingested_at` and `run_id` are retained.

Agent validity is the M1 Type 2 interval. Policy `valid_from`/`valid_to` store M1's
resolved effective windows (end exclusive), including the trimmed research-policy
overlap; raw declared windows remain in the archived source. A fact's applied
version is resolved using its own event timestamp. This also enriches correlated
SIEM alerts, for which M1 canonical rows left the policy version empty. An unknown
policy profile keeps a null applied version and unknown violation flag.

All facts carry natural actor/release identifiers, persistent agent key, applied
policy version, date/time keys and file/record/line provenance. Unmatched SIEM
alerts retain null session/actor/flow keys; ambiguous alerts retain M1's nearest
candidate and explicit `ambiguous` status. The source alert and flow attributes
remain available for auditing the correlation.

`dim_date` includes every day from 31 January through 1 April 2026, extending to
any earlier/later usable accepted or rejected timestamp. The actual accepted pack
starts on **30 January at 23:59:28 UTC**, so that day is included. Undated records
use `date_key=0` (sentinel date 1900-01-01), with null `time_key`; this is a missing
value bucket, not an inferred event date. Reference-source quality rows are also
undated. Time keys are `hhmm`, including `0` for midnight, with six-hour bands.

Sessions retain start and terminal IDs/sequence/ingest times, task category,
expected tool categories, attempt/turn/event/late counts and trace completeness.
Duration is earliest terminal time minus earliest start; a missing terminal keeps
null duration/status. Trace completeness means at least one turn and contiguous
sequence numbers starting at 1. The pack has no `task_description`, so it stays
null. Missing tokens, prices and retries remain null, rather than becoming zero.
Lists use PostgreSQL text arrays. Reject payloads use JSONB, preserving original
values and the shared closed rejection ENUM; missing record IDs use the stable
empty-key sentinel and `source_record_id=line:<physical line>`.

## Catalogue prerequisite and quality population

Phase 2 needs `dim_source_file` before any fact. The catalogue therefore records
all **11 raw files** (nine batch sources, hold-out stream and labels) and production
curated/quarantine files with logical relative path, format, byte size, SHA-256,
record count, first-seen UTC timestamp and manifest hash as run ID. CSV counts are
logical records, JSON counts are array/alert items, and Parquet uses footer counts.
Reading label-file metadata does not join labels into features or scoring.
Catalogue output and warehouse reports are excluded from their own manifest.
The generated manifest is `output/catalog/source_catalog.parquet`.

The three behaviour/risk aggregates are SQL over the semantic facts. Data quality
needs the original source-record grain: sessions collapse lifecycle records and
dimensions collapse aliases. Its SQL therefore unions a **temporary accepted-source
lineage stage** with `fact_rejected_record`. The temporary stage has explicit
non-null/reference checks before COPY and is discarded inside the transaction;
no extra permanent fact table is introduced. This is the deliberate adaptation of
the plan's “SQL over facts” wording required to reconcile every intake record.
Only the nine batch sources enter quality counts; stream/label files are catalogued
but unprocessed. Received = accepted + rejected. Late counts cover accepted
activity with ingest minus event time greater than 10 seconds, matching M1.

## Aggregate populations

- Agent daily: sessions on start day; tool/flow counts and policy violations on
  their own event day. Tool counts include retries and late records. The known-policy
  tool count excludes null policy evaluations; null violation flags are not false.
- Tenant risk: all accepted sessions on start day; distinct sessions with a known
  tool or egress violation, so the numerator never exceeds the session denominator.
- Policy daily: known applied versions only; tool attempts, tool violations,
  network flows and egress violations on event day. Unknown profiles remain in facts.
- Quality daily: received/rejected counts at original source grain, and accepted
  late counts. Missing timestamps and reference rows enter date 0.

These are counts, not rounded rates. Later Phase 6 analyses can state their own
explicit terminal-session and known-policy denominators using the retained facts.

## Atomic loading and replay

`run_batch` always validates the raw pack first. Within one PostgreSQL transaction,
the loader applies additive DDL, obtains a batch advisory lock, resolves persistent
keys, and loads catalogue → dimensions/bridges → facts → aggregates. Each validated
frame is copied into a temporary staging table. `INSERT … ON CONFLICT` uses the
listed natural key and updates mutable attributes; key-only bridges do nothing on
conflict. A staging-to-target join must preserve the exact input count. Facts are
never replaced or truncated. Timestamp conversion refuses nanosecond loss.

Aggregate rows are rebuilt by deleting covered date partitions and inserting their
validated SQL results in the same transaction, including empty covered days.
Thus readers cannot observe deleted partitions without replacement. A schema,
transformation, COPY or SQL failure rolls back the entire transaction. Warehouse
contract failures halt instead of dropping generated facts and corrupting totals;
row diagnostics use the shared reason priority and preserve the warehouse boundary
payload under `output/warehouse_quarantine/`. They are distinct from original raw
rejects. Success report/manifest files are published only after database commit.

Replay verification is for the same immutable telemetry pack. The catalogue keeps
changed-file versions, but historical snapshot correction/deletion semantics for
replacement packs are outside Phase 2; use a separate database for a different pack.

`tests/test_idempotency.py` is an explicit PostgreSQL integration script, outside
DB-free unittest discovery. It validates the full raw pack, then runs the whole
warehouse load twice in a disposable schema and compares **count and ordered
full-row MD5 checksum for all 21 tables**. It independently reconciles fact grains,
nulls, tokens/cost, session durations, quality intake and aggregate totals against
pandas/source counts. It also tests stable keys after shuffling and a sequence gap,
and rollback after a valid write followed by a contract failure. The enclosing
transaction rolls back the test schema. Notebook 02 demonstrates the same workflow
and the policy time-travel join on the normal warehouse.

Phase 3's DuckDB policy flattening and Phase 4's storage benchmarks remain separate.

## Implementation references

- Supplied Lab 5 `01_model_and_store_solution.ipynb`: local teaching reference;
  not executed by the project.
- [Psycopg row-wise COPY](https://www.psycopg.org/psycopg3/docs/basic/copy.html):
  adapted Python values, transactional temporary staging.
- [PostgreSQL INSERT / ON CONFLICT](https://www.postgresql.org/docs/17/sql-insert.html):
  natural-key conflict targets and attribute updates.
