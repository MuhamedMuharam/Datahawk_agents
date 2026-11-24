# Task 2 · Warehouse and storage

The brief asks for two things:

- **the warehouse**: the star schema in PostgreSQL, with versioned `dim_agent` and `dim_policy`,
  loaded idempotently, with the run-twice test;
- **the storage**: the curated activity as partitioned Parquet, benchmarked against CSV, queried
  directly from DuckDB, with its size, query time and what the partition key did to the file count.

Walkthrough with real output: [notebooks/02_warehouse.ipynb](../notebooks/02_warehouse.ipynb).
Every table and column: [data_dictionary.md](data_dictionary.md). Every choice and why:
[decisions.md](decisions.md) (W and P rows).

## 1 · Where Task 2 sits: the zones of the pipeline

The brief names three zones, **raw → curated → warehouse**. They are the usual medallion layers,
bronze, silver and gold, and M1 already uses the names bronze and silver.

| Layer | Brief's name | What it holds | Where | Checked by |
|---|---|---|---|---|
| Bronze | raw | the 9 files as read, nothing fixed | in memory only (the raw files themselves are the bronze copy) | Pydantic, record by record (step 2) |
| Silver | curated | 14 cleaned tables, and the canonical activity built from them | `output/silver/*.parquet`, `output/canonical_activity.parquet`, `output/parquet/activity/` | Pandera, table by table (step 4) |
| Gold | warehouse | the star schema and aggregates, ready for questions | PostgreSQL | Pandera against each table's definition, before every write |
| (aside) | quarantine | everything refused, with one reason, its file and line | `output/quarantine/`, `fact_rejected_record` | |

Data only moves forward, and only through the check at each boundary. Nothing is dropped
without a trace: for every raw file, **received = accepted + rejected**.

Task 2 is steps 6 and 7 of `run_batch`:

| Step | What | Code |
|---|---|---|
| 1–5 | read, Pydantic, M1 cleaning, Pandera, M1 integration (Task 1) | `contracts/`, M1's `kestrel_clean` |
| 6 store | the canonical activity → Parquet, one folder per day | `warehouse/storage.py` |
| 7 load | the canonical activity and silver tables → PostgreSQL | `warehouse/load.py` |

## 2 · The curated activity table

**The curated activity table is the canonical activity table.** M1's brief lists *"Curated
canonical activity table and rejects table"* as one deliverable, so when M2 says "the curated
activity table", it means that table: one row per event from all four event sources (agent
activity, network flows, sandbox audit lines, SIEM alerts), 22 columns, 1,156,592 rows.

M2 does **not** read M1's output file (`M1/output/canonical_activity.parquet` exists only after
running M1, and isn't in Git). M2 calls M1's functions again on the raw files (steps 1, 3 and 5)
and writes its own copy, so it depends only on the raw files and M1's code. It is written twice:

| File | What it is | Who reads it |
|---|---|---|
| `output/canonical_activity.parquet` | one file, 22 columns, times in microseconds | Spark in Task 5 (Spark can't read nanoseconds) |
| `output/parquet/activity/event_date=<day>/data_0.parquet` | the same rows plus `event_date`, one folder per UTC day | DuckDB, and the benchmark |

## 3 · Every file in Task 2

| File | Its one job |
|---|---|
| `run_batch.py` (steps 6–7) | calls `storage.write_partitioned()`, then `load_warehouse()` |
| `config.py` | paths (`CANONICAL_PATH`, `PARQUET_ACTIVITY_DIR`), the database URL, the natural key of every table (`TABLE_KEYS`, `POLICY_LIST_KEYS`) |
| `warehouse/schema.sql` | every table, key, foreign key and index; run at the start of every load, it only creates what is missing |
| `warehouse/dimensions.py` | one function per dimension, built from the silver tables; `policy_lists()` for the three policy-list tables |
| `warehouse/facts.py` | `with_context()` gives every canonical event its context and lineage columns; then one function per fact |
| `warehouse/aggregates.py` | three aggregates as SQL inside PostgreSQL; `data_quality_metrics` counted in pandas |
| `warehouse/checks.py` | reads a table's columns, types and keys from PostgreSQL and checks the frame with Pandera before the write |
| `warehouse/load.py` | `load_warehouse()`: catalogue → dimensions → facts → aggregates → a final count, in one transaction |
| `warehouse/storage.py` | **not PostgreSQL**: plain Parquet files on disk, read by DuckDB inside Python and by Spark. `write_partitioned()` (step 6), `benchmark()`, `row_groups()` (reads a file's footer), `files_scanned()` (how many files a query opened) |
| `beyond_tables/catalog.py`, `beyond_tables/policies.py` | Task 3, used by the load: the catalogue of the 11 raw files (→ `dim_source_file`) and the policies flattened in DuckDB (→ `dim_policy` and the three list tables); see [beyond_tables.md](beyond_tables.md) |
| `tests/test_warehouse.py` | fast tests: dimensions, `copy_rows`, the catalogue, settings |
| `tests/test_storage.py` | fast tests: one folder per UTC day, a rerun replaces it, a one-day query opens 1 file, the footer read |
| `tests/test_idempotency.py` | the brief's run-twice test (section 7) |
| `notebooks/02_warehouse.ipynb` | the walkthrough with real output (section 10) |

`storage.py` sits in `warehouse/` because it is the second half of the same task, but it is a
different store: files instead of a server, DuckDB and Spark instead of PostgreSQL, step 6
instead of step 7. It needs no database: `run_batch --no-db` still writes the files.

## 4 · The tables, and why each one is there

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
| `dim_source_file` | raw file of the pack (11 rows) | the pointer back to the raw source file (see below) |
| `policy_allowed_tool` | (policy version, tool) | the policy-violation rate: a tool call violates its policy when its tool has no row for the policy version applied |
| `policy_egress_host` | (policy version, host) | the egress-violation rate: is a flow's host on the list? Entries can be wildcards (`*.public-data.example`), matched with `LIKE`, never `=` |
| `policy_denied_port` | (policy version, port) | did a flow try a port the sandbox may never use (22, 23, 445, 3389, …)? |

**Why the catalogue is built in Task 2 when Task 3 describes it.** The brief puts the
requirement in Task 2's data model, *"a pointer back to the raw source file must survive into the
warehouse"*, and the instructions in Task 3: *"catalogue each source file by path, format, size,
content hash, row count, and ingestion time, so the warehouse can point back at exactly what it
was built from"*. Every fact row needs its `source_file_id` when it is loaded, and
`data_quality_metrics` is counted per raw file. A foreign key must point at a row that exists, so
`dim_source_file` has to be filled before any fact. Waiting for Task 3 would mean loading the facts
without their pointer and loading them again later. The code is `beyond_tables/catalog.py`,
explained with Task 3 in [beyond_tables.md](beyond_tables.md).

The SHA-256 hash is what makes the pointer exact: if a raw file ever changes, its hash changes and
it gets a new row, while the old warehouse rows still point at the version they came from.

**Why a policy's lists need their own tables.** A policy in `sandbox_policies.json` holds lists:

```
"allowed_tools": ["tl_web_fetch", "tl_vector_search", "tl_summarize"],
"network": { "egress_allowlist": [...], "denied_ports": [22, 23, 445, 3389] }
```

`dim_policy` has one row per policy version (the brief's key), so a list can't be rows of
`dim_policy`. Squeezed into one column, it can't be joined on: "was this tool in version 2's
list?" becomes a text search inside a column. So each list becomes a small table with one row per
(policy version, item). They are built in DuckDB, as Task 3 asks (`beyond_tables/policies.py`). Example,
`sp_research_std` version 3: 3 tools, 3 hosts and 4 ports become 3 + 3 + 4 rows. The file-system
scopes are only read, never joined on, so they stay as `text[]` columns in `dim_policy`.

**Versioned dimensions.** `dim_agent` has one row per `(agent_id, release_version)`, with the
dates that version ran. `dim_policy` has one row per `(sandbox_profile_id, policy_version)` and
two pairs of dates: as written in the source (`valid_from`, `valid_to`) and M1's resolved,
non-overlapping window (`effective_from`, `effective_to`), which the joins use. They differ for
the research policy: v2 says it ends on 1 February, but v3 already starts on 25 January.

## 5 · What is in each fact table, and why

Every fact has the same two blocks of columns, then its own.

**Context** (all 7 facts): `session_id, tenant_id, agent_id, release_version, agent_sk,
sandbox_profile_id, policy_version_applied, date_key, time_key, event_time_utc`

- `agent_id`, `release_version`, `policy_version_applied` are the brief's requirement: *"Facts
  carry agent_id, release_version, and the policy_version_applied derived in Milestone 1."* They
  make "was this allowed **then**?" answerable: the policy version in force at the event's own
  time, not today's.
- `agent_sk` is the integer key of the agent version, for fast joins.
- `date_key`, `time_key` join to `dim_date` and `dim_time`: group by day, weekday or hour band.
- `tenant_id` groups by tenant without a join through the agent.

**Lineage** (6 facts): `source_file_id, source_record_id, source_line`, the brief's *"stable
source identifiers and a pointer back to the raw source file"*. `fact_rejected_record` has the
file and line too, as part of its key.

| Fact | One row per | Its own columns | Answers |
|---|---|---|---|
| `fact_session` | session | task, start and end, `duration_s`, terminal status, event / turn / tool counts, late count, `trace_complete` | success and error rate, p50 / p95 duration, trace completeness |
| `fact_prompt_turn` | LLM turn | model, `tokens_in`, `tokens_out`, `cost_usd`, `latency_ms`, `finish_reason`, `injection_indicators`, lateness | cost, injection-indicator rate, late events |
| `fact_tool_call` | tool attempt (a retry is its own row) | tool and version, status, error class, `retry_number`, `finished_at_utc`, `latency_ms`, `bytes_out`, `is_policy_violation` | policy-violation, failure and retry rates |
| `fact_network_flow` | egress attempt | source IP, destination host / IP / port, verdict, `is_egress_violation` | egress-violation rate, blast radius |
| `fact_sandbox_decision` | audit-log line | action, decision (ALLOW / DENY), target | denial rate, escalation attempts |
| `fact_siem_alert` | alert | severity, technique, matched `flow_id` and session, `match_status` | correlation coverage |
| `fact_rejected_record` | refused record | `reason` (the 11-value enum), `raw_payload` as it arrived | rejected-record rate |

`fact_sandbox_decision` has no id in the source, so its key is file + line.
`fact_rejected_record` has no foreign keys on its ids: a record rejected for an unknown agent must
still be storable.

## 6 · How a load works

`run_batch` step 7 calls `load_warehouse(connection, silver, canonical)` inside **one
transaction**: if anything fails, nothing is written.

1. run `schema.sql` (creates missing tables only), set UTC, lock out a second loader;
2. the catalogue of the 11 raw files (`beyond_tables/catalog.py`) → `dim_source_file` (`ON CONFLICT DO NOTHING`: the first time
   a file was seen is kept); read back each file's `source_file_id`;
3. dimensions, with `dim_policy` and the three policy-list tables from the DuckDB flattening
   (`beyond_tables/policies.py`); read back `agent_sk` for each agent version;
4. the seven facts (each must reconcile to the canonical activity), then `dim_date`, last because
   its range includes the rejected records' dates;
5. aggregates: delete the load's dates, then insert;
6. a final check: per raw file, records received in the warehouse = rows in the file.

Every table write is the same three moves: the Pandera check (`checks.py`), `COPY` into a
temporary staging table, then `INSERT … ON CONFLICT (natural key) DO UPDATE`. A row whose key
already exists is updated, not added again: that is why a second load changes nothing.

## 7 · Idempotency: the run-twice test

`tests/test_idempotency.py` loads the full pack twice into a throwaway schema and compares, for
each of the 22 tables, its row count and a checksum of all its rows. It also recomputes fact
counts, token and cost sums, durations and aggregate totals in pandas, and checks that a broken
row halts the load and leaves every table as it was.

**What md5 is.** `md5` is a hash function: it turns any text, however long, into a 32-character
fingerprint, e.g. `md5('hello') = 5d41402abc4b2a76b9719d911017c592`. The same text always gives
the same fingerprint, and changing even one character gives a completely different one. It is
not used for security here, only to compare.

**How the test uses it.** For each table:

```sql
SELECT count(*), md5(string_agg(t::text, '' ORDER BY <natural key>)) FROM <table> t
```

`t::text` writes a whole row as one line of text, `string_agg` joins every row of the table into
one long text (in key order, so the order never changes), and `md5` turns that into one
fingerprint. Two loads give the same fingerprint only if every value of every row is the same, so
22 counts and 22 fingerprints compared before and after prove the second load changed nothing,
without comparing 1.2 million rows one by one.

**Result: passed.** All 22 tables are identical after the second load (`stream_activity`, filled only by the stream consumer, is empty in this test).

## 8 · Results on the pack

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

Session event counts sum to 927,053 accepted activity events; with the flow, audit and alert facts
that is the 1,156,592 canonical events. Data quality counts 1,167,964 received records in the 9
batch files, 11,313 of them rejected.

**Indexes.** `schema.sql` ends with 7 indexes on the columns the analyses join and filter on.
`SELECT count(*) FROM fact_tool_call WHERE session_id = …` takes **40 ms** as a parallel
sequential scan of 320,016 rows without the index, **0.06 ms** as an index-only scan with it.

## 9 · Partitioned Parquet, the CSV benchmark, DuckDB

**What step 6 writes.** `storage.write_partitioned()` writes the curated activity (the canonical
activity plus `event_date`, the UTC day) to `output/parquet/activity/`, as Parquet with zstd,
sorted by time and **partitioned by `event_date`**: 61 folders (`event_date=2026-01-30` …
`event_date=2026-03-31`), one file each, about 0.4 MB. DuckDB reads the folder as one table with
`read_parquet('…/**/*.parquet', hive_partitioning = true)`, which turns the folder names back into
the `event_date` column.

**Who chose the partition key.** The brief doesn't name one; it asks to *"report … what **your**
partition key did to file count"*, so choosing it is part of the task. We followed Lab 5's rule: a
column queries **filter on** that has **few values**. `event_date` fits: the analyses ask about
days and weeks, there are 61 days, and a one-day query opens 1 file of 61. It is the **UTC** day,
like every timestamp in M2 and like `dim_date`.

**The two questions**, written out in notebook 02 (`{table}` is where the `FROM` goes, so the same
question runs on every layout):

```sql
-- one day: tool calls and violations per tenant on 15 March (4 of 23 columns)
SELECT tenant_id, count(*) AS tool_calls, count(*) FILTER (WHERE is_policy_violation) AS violations
FROM {table}
WHERE event_date = DATE '2026-03-15' AND activity_type = 'tool_call'
GROUP BY tenant_id ORDER BY tenant_id

-- whole table: events per activity type (one column of every row)
SELECT activity_type, count(*) AS events FROM {table} GROUP BY activity_type ORDER BY activity_type
```

**The benchmark.** `storage.benchmark()` writes the same 1,156,592 rows five ways and times both
questions with DuckDB, straight on the files, best of three runs, in seconds, on the development
machine:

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
  every row group spans the two months, so 15 March could be in all 10; sorted by time, it is in
  1 of 12, and the rest are skipped unread. Sorting also makes the file smaller.
- **Partition pruning:** on the partitioned folder, the one-day query opens **1 of the 61 files**;
  DuckDB decides from the folder names alone (`EXPLAIN ANALYZE`: "Scanning Files: 1/61").
- **What the partition key did to file count:** by day, 61 files. By day and hour, 1,450 files of
  about 25 KB: every one must be found and opened and its footer read before any row is (the
  **small-files problem**). Both queries get about ten times slower than by day, and the total
  grows by half because every small file repeats its own footer and compresses less.
- **Why by day, then:** at 23 MB the whole table fits in one file, so on one laptop partitioning
  makes the one-day query no faster than the sorted single file and the whole-table query a little
  slower. It pays off as the data grows (one day stays one small file, so a one-day question stays
  cheap) and when a day must be rewritten: one folder is replaced, not the whole table.

## 10 · The notebook, section by section

| § | What the cell calls | What it shows | Why it matters |
|---|---|---|---|
| setup | finds the repo root, imports, connects to PostgreSQL | the database URL | |
| 1 | `run_contracts()` | 1,156,592 accepted events, 11,313 rejected; also writes the 61 Parquet files (step 6) | the warehouse's input is steps 1–6 |
| 2 | `dim_policy()`, `policy_lists()`, `dim_agent()` in pandas, no database yet | every table and why it is there; research v2 / v3 dates; one policy's lists as rows; agent versions | understand the model before loading it |
| 3 | `load_warehouse()` in one transaction | rows per table | the load |
| 4 | a SQL join: fact → `dim_policy` → `policy_allowed_tool` | `tl_code_exec` under the analytics policy: 183 violations under v1, 0 under v2 | "was this allowed then?" in one join |
| 5 | three queries | the 11 catalogue rows; a tool call traced to its file and line; one rejected record per reason with its raw payload | lineage |
| 6 | `EXPLAIN ANALYZE` with the index dropped (inside a rolled-back transaction), then with it | 40 ms sequential scan against 0.06 ms index-only scan | what an index buys |
| 7 | `load_warehouse()` a second time | 22 tables, same counts and checksums | idempotency |
| 8 | the folder list; the two questions written out; the one-day question on the folder; `files_scanned()` | 61 folders; the one-day answer; 1 of 61 files opened for a day, 61 of 61 for the whole table | partition pruning |
| 9 | `storage.benchmark()` with the two questions | the five-layout table | CSV against Parquet |
| 10 | `storage.row_groups()` on the unsorted and sorted files | 15 March in all 10 row groups unsorted, 1 of 12 sorted | why step 6 sorts by time |
| 11 | rows of the benchmark table, then the check cell | 61 files by day; ~1,450 by hour, about ten times slower | what the partition key did to file count |
