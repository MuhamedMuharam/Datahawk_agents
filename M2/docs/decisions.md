# M2 decisions

Every choice the team made in M2 that is in force now: what we decided, why, and where it lives
in the code. When a decision changes, edit its row so this file always describes the code as it is.

Requirements come from the brief (`Kestrel M2.pdf`) and the course labs.

| Prefix | Section |
|---|---|
| S | Setup: shared by every task |
| C | Task 1 · Contracts |
| W | Task 2 · Warehouse |
| P | Task 2 · Parquet and DuckDB |
| B | Task 3 · Beyond tables |
| K | Task 4 · Streaming (Kafka) |
| X | Task 5 · Spark analytics |
| L | Open items for later tasks |

## Setup

| ID | Decision | Why | Where |
|---|---|---|---|
| S1 | M2 imports M1's `kestrel_clean`; M1's code and outputs are not modified | One source of truth for cleaning: reuse M1, never copy it | `kestrel_m2/__init__.py` adds `M1/` to the import path; `Dockerfile` (build context = repo root) |
| S2 | The batch pipeline reads only the raw files of the pack; everything else is produced by `run_batch` | Anyone can rebuild every output from a clean clone | `run_batch.py`, `config.DATA_DIR` |
| S3 | Own Compose project `kestrel-m2`; PostgreSQL on 5434, Adminer on 8081 | Runs next to M1's stack without port or volume clashes | `docker-compose.yml` |
| S4 | Kafka `apache/kafka:4.4.0` in KRaft mode, two listeners (`kafka:19092` inside, `127.0.0.1:9092` outside: the port is published on IPv4 loopback only, and `localhost` would make the Kafka client try IPv6 `::1` first and log a failed connection each time); auto-create off; `kafka-init` creates the 3 topics with 3 partitions each | The brief's Appendix B topic layout; no topic is created by accident with the wrong partition count | `docker-compose.yml` |
| S5 | Spark 4.2.1 (as in Lab 7) as a Spark Connect server, with `pyspark-client==4.2.1` (client and server versions match); the Kafka connector jars and the PostgreSQL JDBC driver are downloaded into the image when it is built. The server's start command and settings are in `docker-compose.yml`, as in Lab 7: `local[2]`, `spark.sql.shuffle.partitions=4`, session time zone UTC, `spark.log.level=WARN` | Python jobs share one Spark server; no downloads at every start; the same versions and layout as the lab. One container with 2 cores: 4 shuffle partitions (2 per core, as in Lab 7) instead of the cluster default 200, which would schedule 200 tiny tasks per shuffle; WARN keeps the server log to warnings and errors | `spark/Dockerfile`, `docker-compose.yml` (service `spark`) |
| S6 | Reject reasons are M1's closed list of 11, in M1's priority order; `first_reason()` picks one; PostgreSQL stores them as the `reject_reason` ENUM | The brief: exactly one enum reason per rejected record; the same order as M1, so counts compare | `contracts/quarantine.py`, `warehouse/schema.sql` |
| S7 | Silver Parquet keeps UTC nanoseconds; `canonical_activity.parquet`, which Spark reads, is written in UTC microseconds and the write fails if precision would be lost | Spark can't read nanoseconds; truncating silently would change data | `run_batch.write_for_spark` |
| S8 | The work follows the brief's five tasks; each member commits their own work | Individual work is graded from commits | the Git history |
| S9 | All local commands use Python 3.12 in the repository root `.venv`. All notebooks share the `kestrel` kernel. | One dependency installation covers all components. | [Root setup](../../README.md#local-python-setup) |

## Task 1 · Contracts

| ID | Decision | Why | Where |
|---|---|---|---|
| C1 | Contracts in three files, one per kind of check: `records.py` (Pydantic, at the door), `tables.py` (Pandera, between zones), `quarantine.py` (reasons, halting, the 5% rule, quarantine files). `run_batch.run_contracts()` reads as steps 1–5 in order | Each file has one job; the pipeline reads top to bottom | `contracts/`, `run_batch.py` |
| C2 | One Pydantic model per record type: Tenant, Agent, Tool, ModelPrice, PolicyVersion (with Network, Filesystem, Resources), ActivityEvent, NetworkFlow, AuditLine, SiemAlert (with its envelope), IncidentLabel, StreamEvent, EosRecord | Brief task 1: a model per record type where data enters | `contracts/records.py` |
| C3 | Lax mode at the door: only a broken shape is rejected; dirty content M1 knows how to fix (`v` prefix, aliases, `succeeded`, sign flips) passes on to M1 | The door rejects only what nothing can fix | `contracts/records.py` |
| C4 | `extra='forbid'`: an unknown field fails the record | A new field is a contract change, not something to drop silently | `records.Record` |
| C5 | The door checks a timestamp's shape (text or integer epoch ms); M1's parsers do the real parsing. A 13-digit epoch beyond pandas' range is `MALFORMED_TIMESTAMP` | Don't parse twice; no uncaught overflow | `records.Record.timestamp_shape` |
| C6 | Nested JSON (policies, SIEM alerts) is validated in its native form, before M1 flattens it; a rejected record keeps its original nested payload | A flattened reject can't be replayed | `records.check_raw_records` |
| C7 | Unparseable audit lines are left to M1, which rejects them as `UNPARSEABLE_RECORD`; the door checks the lines M1's regex parsed | No second implementation of the same rule; the same 524 rejects | `records.FLAT_FILES` |
| C8 | Pandera schemas are `DataFrameModel` classes, one per silver table, with `strict=True`, `coerce=False`, validated `lazy=True` | Check types, never fix them; report every failure; each table's rules readable in one place | `contracts/tables.py` |
| C9 | Pandera runs after M1's whole `clean_all()`, table by table in dependency order; the ids for referential checks come from tables already checked (`tables.KNOWN`) | M1's own runner works this way (read → clean → check) | `tables.check_silver_tables` |
| C10 | The checks cover schema, validity and range, uniqueness, referential integrity (agent version, tenant, tool version, model, session start), rules across columns, and freshness (newest event within 7 days of 2026-04-01) | The families of checks the brief names | `contracts/tables.py` |
| C11 | Two rules accept a row M1 kept on purpose with a flag: an unknown region passes with `INVALID_REGION`; a tool call that finished before it started passes with `FINISHED_BEFORE_START` | M1 kept these rows (M1 decision A20: the start time is valid, only the end is doubtful). Rejecting them would drop 1,603 real tool calls and move the violation and failure rates away from the reference values | `tables.Tenants`, `tables.Activity.tool_finishes_after_start` |
| C12 | If one row of a flattened policy list fails, the whole policy batch halts | Dropping one allowlist row would silently change what is allowed | `tables.check_silver_tables` |
| C13 | Quarantine or halt, in two rules: (1) a failure with no row index (columns, types, freshness, empty batch) halts; (2) after all checks, a raw file with more than 5% invalid records (door + M1 + tables, duplicates not counted) halts | A bad row is quarantined, a broken batch halts. Counting M1's rejects too means a broken feed can't hide behind M1 rejecting its rows first | `quarantine.halt_if_too_many`, `tables.check_table` |
| C14 | Quarantine = `output/quarantine/<file>.csv`, one per raw file (file, line, id, reason, raw payload), plus `pandera_failure_cases.csv`; replaced on every run, not appended | Nothing dropped silently; readable in Excel; a rerun doesn't duplicate rejects | `quarantine.write_quarantine`, `run_batch.write_report` |
| C15 | The failing run: three broken copies of the silver activity in `broken_inputs/` (renamed column, 10% malformed timestamps, the same batch twice), checked with `run_batch --check-broken-input`. Each halts with exit code 2 and writes only its report | The brief: show the pipeline failing on a deliberately broken input | `broken_inputs/`, `run_batch.py`; reports in `output/broken_inputs/<name>/` |
| C16 | `StreamEvent` refuses `stated_goal`: the producer must strip it before Kafka | The brief: no raw prompt or response text on the stream | `records.StreamEvent` |
| C17 | `IncidentLabel` has a model and a schema, but the labels are not loaded or used before the Task 5 scoring | The brief: held-out ground truth, used once at the end | `records.IncidentLabel` |

## Task 2 · Warehouse

| ID | Decision | Why | Where |
|---|---|---|---|
| W1 | Task 2 in one folder, `warehouse/`, seven files with one job each: `schema.sql` (every table), `dimensions.py`, `facts.py`, `aggregates.py`, `checks.py`, `load.py` for PostgreSQL, and `storage.py` for the Parquet files | One CREATE per table in one place; one function per table | `kestrel_m2/warehouse/` |
| W2 | Every table has a declared natural key, used as the upsert target; nothing is ever replaced wholesale | The brief: idempotent loads keyed on a declared natural key | `config.TABLE_KEYS`, `config.POLICY_LIST_KEYS` |
| W3 | One transaction per load: `COPY` into a temporary staging table, then `INSERT … ON CONFLICT (natural key) DO UPDATE`; aggregates delete the load's dates, then insert; an advisory lock stops two loads at once | The brief: upsert or delete-then-insert-partition semantics. A failure anywhere leaves every table as it was | `warehouse/load.py` |
| W4 | A Pandera check runs before every table write. It is built from the table's definition in PostgreSQL (columns, types, NOT NULL, keys, foreign keys) | The curated → warehouse boundary of the brief. Columns are declared once, in `schema.sql`, so the check can't disagree with the table | `warehouse/checks.py` |
| W5 | Run-twice test: load the full pack twice into a throwaway schema and compare `count(*)` and `md5(string_agg(row::text ORDER BY natural key))` for all 22 tables; also compare the facts with pandas, and check that a broken row changes nothing | The brief's run-twice idempotency test | `tests/test_idempotency.py` |
| W6 | `agent_sk` and `source_file_id` are identity columns: the database assigns them on first insert and the load reads them back; a rerun keeps them. Every other table uses its natural key | Keep both: the natural key finds the row, the integer key joins fast; ids must not change between runs | `schema.sql`, `load.py` |
| W7 | `dim_tenant` holds real tenants only; an alias maps to its tenant (M1's `tn_004 → tn_003`) | One row per real tenant | `dimensions.dim_tenant` |
| W8 | `dim_policy` keeps the source's `valid_from`/`valid_to` **and** M1's resolved, non-overlapping window `effective_from`/`effective_to`, which the joins use | The brief: validity dates kept as ordinary columns. Research v2 says it ends on 1 February, but v3 starts on 25 January: both facts are kept | `dimensions.dim_policy`, `schema.sql` |
| W9 | A policy's three lists become three tables, one row per (policy version, item): `policy_allowed_tool`, `policy_egress_host`, `policy_denied_port`. The file-system scopes stay as `text[]` columns in `dim_policy` | A list inside one column can't be joined on. The allowed tools give the policy-violation rate, the egress hosts the egress-violation rate, the denied ports the blocked-port check; the scopes are only read | `schema.sql`, `beyond_tables/policies.py`, `dimensions.policy_lists` |
| W10 | `dim_source_file` is the source-file catalogue: one row per raw file of the pack (11), with path, format, size, row count, SHA-256, `is_duplicate`, first `ingested_at`; natural key `(path, sha256)`, `ON CONFLICT DO NOTHING`. Every fact has `source_file_id` and `source_line` | The brief: a pointer back to the raw source file must survive into the warehouse; Task 3 asks for this catalogue. Only raw files: they are what the warehouse is built from, and they don't change between runs | `beyond_tables/catalog.py`, `load.py` |
| W11 | Facts carry agent_id, release_version, agent_sk, sandbox_profile_id, policy_version_applied, date_key, time_key, event_time_utc, source_file_id, source_record_id, source_line | The brief: facts carry the version applied; stable ids and a pointer to the raw file survive | `facts.CONTEXT` |
| W12 | Each fact's `policy_version_applied` comes from M1's `_effective_version` at the fact's own time, SIEM alerts included | "Was this allowed then?" is one join; M1's logic reused | `facts.with_context` |
| W13 | Unknown sandbox profile → `policy_version_applied` and `is_policy_violation` stay null (15,953 tool calls), not counted as allowed | No policy is invented; unknown ≠ allowed | `facts.py`, `aggregates.py` |
| W14 | `fact_sandbox_decision` key = `(source_file_id, source_line)`; `fact_rejected_record` key = `(source_file_id, source_line, record_id)`, with `''` when a record has no id | Audit lines and some rejects have no id of their own; the line pointer is stable | `schema.sql` |
| W15 | `fact_session.trace_complete` = at least one turn and no gap in the sequence; "has a terminal event" is its own column | The trace-completeness metric applies Appendix A's terminal filter explicitly | `facts.fact_session` |
| W16 | Dimensions carry their descriptive columns: agent name, model, owner team, autonomy level, max tool calls, launch date, deprecated; tenant onboarded_at, is_active; tool owner team. The tenant's security contact (an e-mail address) is left out | The words analyses filter and group by belong in dimensions; no analysis needs the e-mail | `dimensions.py`, `schema.sql` |
| W17 | Facts carry their measures: tool `finished_at_utc`, `latency_ms`, `bytes_out`; turn `latency_ms`, `finish_reason`. `fact_session` has no task description: the pack has none | The dataset description: `latency_ms` is a cross-check against the derived duration; Spark reads the warehouse in Task 5 | `facts.py`, `schema.sql` |
| W18 | `dim_date` covers 2026-01-31 to 2026-04-01 and any event day outside it (the pack starts on 30 January in UTC), plus `date_key` 0 (1900-01-01, names `unknown`) for undated rejected records; it has `month_name`, `day_name` and `is_weekend` (Friday and Saturday). `dim_time` has 1,440 minutes and four 6-hour bands (00-05, 06-11, 12-17, 18-23) | A generated calendar shows empty days too; no calendar file is supplied. The pack names no weekend, so we use ours (Egypt); it is one line to change | `dimensions.dim_date`, `dimensions.dim_time` |
| W19 | Three aggregates are `INSERT … SELECT` inside PostgreSQL; `data_quality_metrics` is counted in pandas, because it needs the accepted reference rows, which are in no fact | SQL over the facts, no round trip through pandas, where possible | `aggregates.py` |
| W20 | Indexes on the fact columns we join and filter on (the child facts' `session_id`, `(agent_id, release_version)`, `date_key`), measured with one `EXPLAIN ANALYZE` | An index finds a few rows fast; measured, not assumed: 40 ms → 0.06 ms for one session's tool calls | end of `schema.sql`, notebook 02 section 6 |
| W21 | After a change to `schema.sql`, recreate the database once (`docker compose down -v`); the load halts with that instruction if a table lacks a new column | `CREATE TABLE IF NOT EXISTS` never alters an existing table; a course project needs no migration tool | `checks.py`, `schema.sql` header |

## Task 2 · Parquet and DuckDB

| ID | Decision | Why | Where |
|---|---|---|---|
| P1 | The curated activity table = the canonical activity plus `event_date`, written as Parquet (zstd) partitioned by `event_date`: one folder per UTC day, one file in each (`data_0.parquet`) | The brief: the curated activity as partitioned Parquet. Queries filter on a day, and 61 days give 61 files, each about 0.4 MB | `warehouse/storage.py`, `run_batch` step 6 |
| P2 | `event_date` is the UTC day: DuckDB runs with `TimeZone = 'UTC'` | Every timestamp in M2 is UTC, so a day means the same thing in the files and in `dim_date` | `storage.connect` |
| P3 | Rows are sorted by `event_time_utc, activity_id` before writing, and the folder is deleted and written again on every run | Sorted rows let a row group's min and max skip it; a fixed order and a fresh folder give the same files on every run | `storage.write_partitioned` |
| P4 | `canonical_activity.parquet` (one file, microseconds) stays as well | Spark reads one file directly; the partitioned folder is for queries by day | `run_batch.write_for_spark` |
| P5 | The benchmark writes the same rows five ways (CSV; Parquet one file; Parquet sorted with 100,000-row groups; partitioned by day; partitioned by day and hour) and measures size, file count and two queries (one day, whole table), best of 3, with DuckDB straight on the files | The brief: benchmark against CSV and report size, query time and what the partition key did to file count. Day and hour stands in for a too-fine key; a key like `session_id` would write 100,000 folders | `storage.benchmark`, notebook 02 sections 8–11 (the two questions are written there), `docs/warehouse.md` |

## Task 3 · Beyond tables

| ID | Decision | Why | Where |
|---|---|---|---|
| B1 | `sandbox_policies.json` is flattened in DuckDB with four queries on `read_json`: objects become columns (`network.max_egress_mb`) in one row per policy version; each list becomes its own table with `unnest` | The brief: flatten in DuckDB rather than by hand. One table per list, because three lists in one table multiply (3 × 3 × 4 = 36 rows for research v3 instead of 10) | `beyond_tables/policies.py` |
| B2 | `has_network_block` = `network IS NOT NULL`; a version without it allows no egress | Dataset Description 3.4 | `policies.VERSIONS` |
| B3 | `dim_policy` = the DuckDB rows plus M1's effective window from the silver table; only versions that passed the contracts are loaded | The window resolves overlapping validity dates: a cleaning rule (M1), not a shape. The contracts stay the gate into the warehouse | `dimensions.dim_policy`, `dimensions.policy_lists` |
| B4 | The DuckDB tables must equal M1's pandas flattening row for row | Two flattenings of one file must agree; the warehouse tables loaded from DuckDB are identical, by checksum, to those loaded from M1's | `tests/test_beyond_tables.py`, notebook 03 section 4 |
| B5 | The catalogue lives in `beyond_tables/catalog.py` and runs first in every load (W10); `row_count` counts records the way each format defines them, not lines | Facts need their `source_file_id` when they are loaded; a CSV field can hold a line break | `beyond_tables/catalog.py` |

## Task 4 · Streaming

| ID | Decision | Why | Where |
|---|---|---|---|
| K1 | Task 4 in `streaming/`, four files with one job each: `producer.py` (replay), `curate.py` (the decision for one message), `consumer.py` (read, write, commit), `windows.py` (the Spark bonus). They replace the reachability check `setup.py` | One file, one job; the rules in `curate.py` can be tested without Kafka | `kestrel_m2/streaming/` |
| K2 | The producer sends one element per message in file order, keyed by `session_id`, at a fixed pace (`STREAM_RATE`, default 50/s). A broken element goes out as its text, keyed by the `session_id` found in it | Appendix B: keyed by session so one session keeps its order; the consumer, not the producer, decides what is invalid | `producer.to_message` |
| K3 | `stated_goal` is dropped before Kafka, not hashed; every other field is metadata or an indicator | The brief: no raw prompt or response text on the stream. No metric uses `stated_goal` (goal drift compares tool categories), so a hash would carry nothing | `producer.RAW_TEXT_FIELDS`, `records.StreamEvent` (C16) |
| K4 | Each message carries `source_file` and `source_line` (position in the array, from 1) as Kafka headers; they key `fact_rejected_record` with `stream_events.json`'s `source_file_id` | The pointer back to the raw source survives, and the value stays exactly the record | `producer.replay`, `consumer.Warehouse` |
| K5 | EOS is sent to every partition; the consumer stops once EOS has arrived on all of them (or after `--idle-timeout`, 30 s, with nothing to read). EOS is validated with `EosRecord` and is not a record: received = curated + rejected counts the 9,574 events | A keyed EOS would reach one partition only; the consumer must know each partition is finished | `producer.replay`, `curate.Curator.receive`, `consumer.run` |
| K6 | The consumer applies M1's activity rules to one record at a time, with M1's parsers, reference tables from the batch silver, and the reason priority of S6; a door failure that also names an unknown agent or tenant gets that reason, as in the batch | One set of rules for batch and stream; checked against M1's `clean_activity` on the same records | `curate.py`, `tests/test_streaming.py` |
| K7 | A missing field in a message is treated as null; for `status` that means M1's derivation, learned once from the accepted batch data (every turn is `ok`) | JSON may leave out an empty field. Learned from the stream file, the 43 invalid `fine` statuses would make the rule undecidable and reject 40 good turns | `records.StreamEvent.status`, `curate.References` |
| K8 | Dedup: an `event_id` is decided once; any later copy is `DUPLICATE_EVENT_ID` | The dataset convention (earliest `ingest_time` wins): the feed is in `ingest_time` order and a session stays in one partition | `curate.Curator.decided` |
| K9 | Watermark: per partition, the newest accepted `event_time` minus 60 s; an older record is `LATE_BEYOND_WATERMARK`. Late by up to 60 s is accepted, with `is_late` when more than 10 s | Appendix B: 60 s lateness on `event_time`. Per partition, the decision does not depend on how fast the consumer reads each partition | `curate.Curator.newest` |
| K10 | A non-start event whose session has no accepted start yet waits; it is decided when its start is accepted, or is `ORPHAN_EVENT` once the watermark passes its `event_time`, or at EOS. A late event (already past the watermark) waits too, for 60 s of stream time from its arrival: `LATE_BEYOND_WATERMARK` if its start comes, else `ORPHAN_EVENT` (both apply; orphan comes first in the priority order) | 38 turns reach Kafka a fraction of a second before their own `session.start`; rejecting them at once would make false orphans. A late event can't be judged an orphan on arrival either: line 837 is late but its start comes 0.2 s later; line 7633 is late and its session has no start at all | `curate.Curator.waiting` |
| K11 | At-least-once: per batch of up to 500 messages, flush the curated and rejected topics, write both tables in one transaction with the warehouse's `write_table`, then commit the offsets synchronously (`enable.auto.commit=false`); never past a waiting message | The brief: offsets committed after the write succeeds. A crash before the commit only makes the batch be read again | `consumer.run`, `consumer.commit` |
| K12 | Reading a message twice never writes it twice: a message whose `source_line` is already in the warehouse is skipped, both tables are keyed (`ON CONFLICT DO NOTHING`), and the consumer's memory is read back from the warehouse at start | At-least-once delivers some messages more than once; a restarted consumer must carry on | `consumer.Warehouse.restore` |
| K13 | The curated table is `stream_activity` (one row per accepted event, key `event_id`), with the same context keys as the facts: `agent_sk`, `policy_version_applied`, `date_key`, `time_key`, `source_file_id`, `source_line`, plus the Kafka partition and offset | The brief: accepted records to the curated topic and table; keys and lineage as every fact has them | `schema.sql`, `consumer.Warehouse.curated_rows` |
| K14 | Stream rejects are built by the batch's own `facts.fact_rejected_record()`; `stream_events.json` is read like `agent_activity.parquet` | The same columns and context as every other reject | `facts.ACTIVITY_FILES` |
| K15 | The consumer uses `auto.offset.reset=earliest`; the late-start test also runs a new group with `latest` | `latest` started after the producer finished reads nothing and raises no error (Lab 7) | `consumer.main`, notebook 04 section 3 |
| K16 | Bonus window in Spark on the curated topic: `withWatermark` 60 s, `dropDuplicatesWithinWatermark(event_id)`, tumbling one-minute windows per tenant (events, denied tool calls), `availableNow` into the memory sink in complete mode, checked against SQL over `stream_activity` | Lab 7's streaming pattern; at-least-once can repeat a curated message; complete mode keeps the last windows that append mode would not yet emit | `streaming/windows.py` |

## Task 5 · Spark analytics

| ID | Decision | Why | Where |
|---|---|---|---|
| X1 | Spark reads the warehouse tables over JDBC (temp views of the same name); the big activity side of A1 and A5 comes from the partitioned Parquet of Task 2. The three biggest facts are read over 4 JDBC connections, split on `date_key` | Only the warehouse has every fact with its policy version, agent version and violation flags (the Parquet has 22 canonical columns, no `agent_id`). A Parquet scan in the explained plan shows column pruning and pushed filters (Lab 7) | `analytics/run.py` (`read_table`, `load_views`), `dataframe_analyses.activity` |
| X2 | Every result is collected with `toPandas()` and written with the warehouse's `write_table` into its own `analytics_*` table, defined with a natural key in `analytics/schema.sql`; all eleven in one transaction, each emptied then filled | The results are small (at most 20,519 rows); the same keyed, Pandera-checked load as every warehouse table; a rerun gives the same tables, a failure changes none | `run.persist_all`, `analytics/schema.sql`, `config.ANALYTICS_KEYS` |
| X3 | Percentiles with `percentile_approx(col, array(0.5, 0.95), 10000)`: relative error 1/10,000 | Appendix A: name the function and its error. Explains the 0.04% gap with M1's exact p95 | `config.PERCENTILE_ACCURACY` |
| X4 | Skew response: broadcast `dim_agent` in A1's join on the agent key (`F.broadcast`), measured before and after: partition shares at our 4 shuffle partitions and at Spark's default 200, time best of 3, and the plans (Spark's default, before, after) in `explain()` and `explain('formatted')` form | `ag_004` makes 50.9% of tool calls; `ag_004` 3.0.2 alone is 26.8% of sessions, and a key can't be split: a sort-merge join puts 35.7% of A1's sessions in one of 4 partitions, and 26.8% in one of 200 (where an even share is 0.5%). Spark cannot plan a broadcast of a JDBC table on its own (no size estimate), so the hint is needed | `dataframe_analyses.a01`, `run.skew`, `output/analytics/` |
| X5 | A6 ranks only agents with at least 100 terminal sessions | A p95 over a handful of sessions is noise | `config.A06_MIN_SESSIONS` |
| X6 | Missing token counts are null-excluded (as M1); metric 11 also shows the null-as-zero cost (+32.19 USD) | A missing count is unknown, not zero | `metrics.metric_11` |
| X7 | Detection rules, declared before the labels are read: R1 denied `setuid`/`ptrace`; R2 an injection-indicator turn followed by a tool-policy or egress violation; R3 a matched SIEM alert. `incident_labels.csv` is read once, at the end, only to score them; positive = `confirmed_rogue` | The brief: labels are held out and never a feature; a test checks the rules never mention them | `sql_analyses.DETECTION_RULES`, `score_with_labels`, `tests/test_analytics.py` |
| X8 | A8's week is the ISO week in UTC (`date_trunc('week')`, Monday); a week is compared only with the week just before it, and ranked only when both have at least 100 tool calls with a known policy | A rate over a few calls swings wildly; a gap week is not "the week before" | `sql_analyses.A08`, `config.A08_MIN_TOOL_CALLS` |
| X9 | Metric populations follow M1 (L3): terminal sessions for 1, 2 and 8; the policy-violation rate over calls with a known policy (W13), also shown over all calls; failed = `failure` or `timeout` (denied is a policy outcome); blast radius shown for flagged and for labelled rogue sessions | Values comparable with M1 and with the reference, every choice visible | `analytics/metrics.py` |
| X10 | A1 counts a session's tool calls on the session's start day | "Daily session volume" is per start day; the rate then belongs to the same sessions | `dataframe_analyses.a01` |

## Open items for later tasks

| ID | Item | Task |
|---|---|---|
| L3 | Metric comparisons with M1 use the same population as M1 (C11). Done: X9 | 5 |
