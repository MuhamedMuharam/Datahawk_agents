# Task 3 · The shapes that are not tables

The brief asks for two things:

- *"Flatten `sandbox_policies.json` in DuckDB rather than by hand"*, and load it as `dim_policy`;
- *"catalogue each source file by path, format, size, content hash, row count, and ingestion time,
  so the warehouse can point back at exactly what it was built from."*

Walkthrough with real output: [notebooks/03_beyond_tables.ipynb](../notebooks/03_beyond_tables.ipynb).
Every choice and why: [decisions.md](decisions.md) (B rows).

## 1 · The code

| File | Its one job |
|---|---|
| `beyond_tables/policies.py` | four DuckDB queries on `sandbox_policies.json`; `flatten_policies()` returns the four flat tables |
| `beyond_tables/catalog.py` | the catalogue of the 11 raw files; `source_catalogue()` returns one row per file |
| `warehouse/dimensions.py` | `dim_policy(policies, silver)` and `policy_lists(policies, silver)` take the DuckDB tables |
| `warehouse/load.py` | step 7 calls both: the catalogue first (→ `dim_source_file`), then `flatten_policies()` (→ `dim_policy` and the three list tables) |
| `tests/test_beyond_tables.py` | DuckDB gives the same rows as M1's flattening; the catalogue's hashes, row counts and duplicate flag |

Nothing new runs on its own: both parts are used inside the warehouse load, `run_batch` step 7.

## 2 · Policies flattened in DuckDB

`sandbox_policies.json` is a list of 10 policy versions, each mixing plain values, **objects**
(`network`, `filesystem`, `resources`) and **lists** (`allowed_tools`, `egress_allowlist`,
`denied_ports`, the file-system scopes). DuckDB's `read_json` reads the file directly: an object
becomes a `STRUCT`, a list a list type. Flattening is then two moves:

| Move | In SQL | Result | Grain |
|---|---|---|---|
| objects become columns | `network.max_egress_mb AS max_egress_mb` | `policy_versions` (10 rows) | unchanged: one row per policy version |
| lists become rows | `unnest(allowed_tools) AS tool_id` | `policy_allowed_tool` (33), `policy_egress_host` (19), `policy_denied_port` (29) | changes: one row per policy version and item |

```sql
-- objects become columns (shortened)
SELECT sandbox_profile_id, policy_version,
       CAST(valid_from AS TIMESTAMPTZ) AS valid_from, CAST(valid_to AS TIMESTAMPTZ) AS valid_to,
       network IS NOT NULL AS has_network_block, network.max_egress_mb AS max_egress_mb,
       resources.max_runtime_s AS max_runtime_s, resources.max_memory_mb AS max_memory_mb,
       escalation_allowed, filesystem.read_scope AS filesystem_read_scope, filesystem.write_scope AS filesystem_write_scope
FROM read_json('sandbox_policies.json')

-- lists become rows, one query per list
SELECT sandbox_profile_id, policy_version, unnest(allowed_tools) AS tool_id FROM read_json('sandbox_policies.json')
```

- **No network block = no egress.** The dataset description says a version with no `network` block
  allows no egress at all, so `has_network_block` is `network IS NOT NULL` (`sp_ops_elevated` v4).
- **One table per list.** Put the three lists in one table and research v3 becomes 3 × 3 × 4 = 36
  rows instead of 3 + 3 + 4 = 10, and anything stored per policy is counted 36 times (Lab 6's grain
  trap).
- **The file-system scopes stay lists** (`text[]` in `dim_policy`): they are only read, never
  joined on.
- **Same as M1, row for row.** M1 flattened the same file in pandas with a Python loop
  (`kestrel_clean.read.read_policies`). The DuckDB tables have exactly the same rows (test and
  notebook section 4), and the warehouse tables loaded from DuckDB are identical, checksum for
  checksum, to the ones loaded from M1's flattening before.

**Into the warehouse.** `dim_policy` = the DuckDB version rows plus M1's effective window
(`effective_from`, `effective_to`). The window is M1's fix for overlapping validity dates (research
v2 says it ends on 1 February, but v3 starts on 25 January). That is a cleaning rule, not a shape,
so it comes from the checked silver table. Only versions that passed the contracts are loaded. The
three list tables are loaded as they come from DuckDB.

## 3 · The source-file catalogue

`catalog.py` writes one row per raw file of the pack. The files themselves are not put in the
database (Lab 6: you index files, you don't ingest them).

| Column | What it is |
|---|---|
| `path` | the file name inside `kestrel-telemetry-pack-v1/` |
| `format` | csv, json, parquet or log |
| `size_bytes` | the file's size |
| `row_count` | records, read the way the format says: data rows of a CSV (not lines: a quoted field can hold a line break), items of a JSON list, rows from a Parquet footer, lines of the log |
| `sha256` | a fingerprint of the file's bytes, read 1 MB at a time: the same bytes always give the same 64 characters |
| `is_duplicate` | the same bytes as an earlier file in the list |
| `ingested_at` | when the file was catalogued; the warehouse keeps the first time it saw this exact file |

In the warehouse it is `dim_source_file`, keyed on `(path, sha256)`. A changed file gets a new hash,
so a new row; the old row stays, and rows loaded from the old file still point at it. Every fact has
`source_file_id` and `source_line`, so any warehouse row leads back to its exact file and line.

The catalogue is filled first in every load, because the facts' `source_file_id` must point at an
existing row. That's why it was built during Task 2; Task 3 gave it its own folder and notebook.

**On the pack:** 11 files, 82.8 MB, 1,183,576 records, no duplicates, hashes identical on every
run. Per raw file, the records received by the warehouse equal the catalogue's row count (notebook
section 7). `incident_labels.csv` and `stream_events.json` are catalogued but not loaded yet: the
labels are held out until Task 5, the stream is Task 4.
