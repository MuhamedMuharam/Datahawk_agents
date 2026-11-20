# Task 2 · Warehouse and storage

The brief asks for two things:

- **the warehouse**: the star schema in PostgreSQL, with versioned `dim_agent` and `dim_policy`,
  loaded idempotently, with the run-twice test;
- **the storage**: the curated activity as partitioned Parquet, benchmarked against CSV, queried
  directly from DuckDB, with its size, query time and what the partition key did to the file count.

Walkthrough with real output: [notebooks/02_warehouse.ipynb](../notebooks/02_warehouse.ipynb).
Every table and column: [data_dictionary.md](data_dictionary.md). Every choice and why:
[decisions.md](decisions.md) (W and P rows).

## 1 · The code

| File | Its one job |
|---|---|
| `warehouse/schema.sql` | every table, its natural key, foreign keys, checks and indexes |
| `warehouse/dimensions.py` | one function per dimension, built from the silver tables |
| `warehouse/facts.py` | one function per fact; `with_context()` gives every event its agent version, applied policy, date and time keys and source line |
| `warehouse/aggregates.py` | three aggregates as SQL over the facts; data quality counted in pandas |
| `warehouse/checks.py` | the Pandera check before each write, built from the table's definition in PostgreSQL |
| `warehouse/load.py` | `load_warehouse()`: everything in order, in one transaction |
| `catalog/source_catalog.py` | the source-file catalogue, loaded as `dim_source_file` |
| `storage/parquet.py` | the partitioned Parquet (step 6), the benchmark, the footer reader |

## 2 · The tables, and why each one is there

**The 17 tables the brief names.**

| Kind | Tables | What they hold |
|---|---|---|
| Dimensions | `dim_tenant`, `dim_agent`, `dim_tool`, `dim_policy`, `dim_date`, `dim_time` | who and what was involved: one row per tenant, agent **version**, tool version, policy **version**, day, minute |
| Facts | `fact_session`, `fact_prompt_turn`, `fact_tool_call`, `fact_network_flow`, `fact_sandbox_decision`, `fact_siem_alert`, `fact_rejected_record` | what happened: one row per session, LLM turn, tool attempt, flow, audit line, alert, rejected record |
| Aggregates | `agent_daily_behaviour`, `tenant_risk_metrics`, `policy_violation_metrics`, `data_quality_metrics` | daily sums of the facts per agent version, tenant, policy version, raw file |

**The 4 tables we added.** The brief doesn't list them by name, but two of its requirements
can't be met without them.

| Table | One row per | Needed for |
|---|---|---|
| `dim_source_file` | raw file of the pack (11 rows) | The brief: *"a pointer back to the raw source file must survive into the warehouse"*; Task 3: *"catalogue each source file by path, format, size, content hash, row count, and ingestion time, so the warehouse can point back at exactly what it was built from"*. Every fact row has a `source_file_id` (and its `source_line`) pointing here. If a file changes, its SHA-256 changes and it gets a new row, so old rows still point at the version they came from. |
| `policy_allowed_tool` | (policy version, tool) | A policy in `sandbox_policies.json` holds lists. A list can't be joined on while it sits inside one column, so it is **flattened** into rows, one per item. This one gives the policy-violation rate: a tool call violates its policy when its tool has no row for the policy version applied. |
| `policy_egress_host` | (policy version, host) | The egress allowlist, for the egress-violation rate. Entries can be wildcards (`*.public-data.example`): matched with `LIKE`, never `=`. |
| `policy_denied_port` | (policy version, port) | The ports a sandbox may never use (22, 23, 445, 3389, …): did a flow try one? |

Example, `sp_research_std` version 3: `allowed_tools` has 3 items → 3 rows in
`policy_allowed_tool`; `egress_allowlist` 3 → 3 rows in `policy_egress_host`; `denied_ports` 4 →
4 rows in `policy_denied_port`. The file-system scopes are short lists that are read but never
joined on, so they stay as `text[]` columns in `dim_policy`.

**Versioned dimensions.** `dim_agent` has one row per `(agent_id, release_version)`, with the
dates that version was running. `dim_policy` has one row per `(sandbox_profile_id,
policy_version)` and keeps two pairs of dates: as written in the source (`valid_from`,
`valid_to`) and M1's resolved, non-overlapping window (`effective_from`, `effective_to`), which
the joins use. They differ for the research policy: v2 says it ends on 1 February, but v3
already starts on 25 January. Every fact carries the agent version and the
`policy_version_applied` at its own time, so *"was this call allowed then?"* is one join
(notebook 02, section 4: `tl_code_exec` under the analytics policy is 183 violations under v1,
0 under v2).

## 3 · How a load works

`run_batch` step 7 calls `load_warehouse(connection, silver, canonical)` inside one transaction:

1. run `schema.sql` (creates missing tables only), set UTC, lock out a second loader;
2. the catalogue of the 11 raw files → `dim_source_file` (`ON CONFLICT DO NOTHING`: the first time
   a file was seen is kept); read back each file's `source_file_id`;
3. dimensions and the three policy-list tables; then read back `agent_sk` for each agent version;
4. the seven facts (each must reconcile to the canonical activity), then `dim_date`;
5. aggregates: delete the load's dates, then insert (three in SQL, data quality from pandas);
6. check: per raw file, records received in the warehouse = rows in the file.

Every table write is the same three steps: the Pandera check (`checks.py`), `COPY` into a
temporary staging table, then `INSERT … ON CONFLICT (natural key) DO UPDATE`. Any failure
rolls the whole transaction back: no table changes.

## 4 · Idempotency: the run-twice test

`tests/test_idempotency.py` loads the full pack twice into a throwaway schema and compares,
for all 21 tables, `count(*)` and `md5(string_agg(row::text, '' ORDER BY natural key))`.
It also recomputes fact counts, token and cost sums, session durations and aggregate totals
from pandas, and checks that a broken row halts the load and leaves every table as it was.

**Result: passed.** All 21 tables are identical after the second load.

## 5 · Results on the pack

| Table | Rows | Table | Rows |
|---|---:|---|---:|
| `dim_source_file` | 11 | `fact_session` | 100,000 |
| `dim_tenant` | 5 | `fact_prompt_turn` | 409,085 |
| `dim_agent` | 21 | `fact_tool_call` | 320,016 |
| `dim_tool` | 17 | `fact_network_flow` | 42,308 |
| `dim_policy` | 10 | `fact_sandbox_decision` | 183,477 |
| `policy_allowed_tool`, `policy_egress_host`, `policy_denied_port` | 33, 19, 29 | `fact_siem_alert` | 3,754 |
| `dim_date` | 63 | `fact_rejected_record` | 11,313 |
| `dim_time` | 1,440 | aggregates (agent, tenant, policy, quality) | 805, 265, 360, 600 |

Session event counts sum to 927,053 accepted activity events; with the flow, audit and alert
facts that is the 1,156,592 canonical events. Data quality counts 1,167,964 received records
in the 9 batch files, 11,313 of them rejected.

**Indexes.** `schema.sql` ends with 7 indexes on the columns the analyses join and filter on.
Measured in notebook 02, section 6: `SELECT count(*) FROM fact_tool_call WHERE session_id = …`
takes **40 ms** as a parallel sequential scan of 320,016 rows without the index, **0.06 ms** as
an index-only scan with it.

## 6 · Partitioned Parquet, the CSV benchmark, DuckDB

**What step 6 writes.** `storage/parquet.py` `write_partitioned()` writes the curated activity
(the canonical activity plus `event_date`, the UTC day) to `output/parquet/activity/`, as
Parquet with zstd, sorted by time and **partitioned by `event_date`**: 61 folders
(`event_date=2026-01-30` … `event_date=2026-03-31`), one file each, about 0.4 MB. DuckDB reads the
folder as one table with `read_parquet('…/**/*.parquet', hive_partitioning = true)`, which turns
the folder names back into the `event_date` column.

**The benchmark.** `parquet.benchmark()` writes the same 1,156,592 rows five ways and queries
each with DuckDB, straight on the files. *One day* = tool calls and violations per tenant on
15 March (4 of 23 columns, filtered on `event_date`); *whole table* = events per activity type.
Best of three runs, in seconds, on the development machine:

| Layout | Size (MB) | Files | One day (s) | Whole table (s) |
|---|---:|---:|---:|---:|
| CSV | 238.4 | 1 | 0.496 | 0.483 |
| Parquet, one file (unsorted) | 30.8 | 1 | 0.005 | 0.005 |
| Parquet, one file, sorted by time, 100k-row groups | 22.8 | 1 | 0.004 | 0.005 |
| **Parquet, partitioned by `event_date`** (what step 6 writes) | 23.7 | 61 | 0.006 | 0.012 |
| Parquet, partitioned by `event_date` and hour | 34.7 | 1,450 | 0.063 | 0.178 |

**What it shows.**

- **CSV against Parquet:** Parquet is 8 to 10 times smaller and about 100 times faster. CSV stores
  rows as text, so every line is read and split; Parquet stores each column together, typed and
  compressed, and reads only the columns a query names.
- **Row groups:** the file's footer holds each row group's min and max `event_date`. Unsorted,
  every row group spans the two months, so 15 March could be in all 10; sorted by time, it is
  in 1 of 12, and the rest are skipped unread. Sorting also makes the file smaller.
- **Partition pruning:** on the partitioned folder, the one-day query opens **1 of the 61 files**;
  DuckDB decides from the folder names alone (`EXPLAIN ANALYZE`: "Scanning Files: 1/61").
- **What the partition key did to file count:** by day, 61 files. By day and hour, 1,450 files
  of about 25 KB: every one must be found and opened and its footer read before any row is (the
  **small-files problem**). Both queries get about ten times slower than by day, and the
  total grows by half because every small file repeats its own footer and compresses less.
- **Why by day, then:** at 23 MB the whole table fits in one file, so on one laptop partitioning
  makes the one-day query no faster than the sorted single file and the whole-table query a
  little slower. It pays off as the data grows (one day stays one small file, so a one-day
  question stays cheap) and when a day must be rewritten: one folder is replaced, not the whole
  table. Day is also the column the analyses filter on, and it has few values.
