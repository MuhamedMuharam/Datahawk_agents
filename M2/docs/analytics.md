# Task 5 · Spark analytics

The brief: *"In Spark, compute the ten analyses of Appendix C of the Dataset Description (five in
the DataFrame API, five in Spark SQL), using at least one multi-table join and one explicit response
to the documented skew. Print the physical plan with `explain()` for one analysis and explain it …
Persist each result as a named PostgreSQL analytics table, validate two of them against an
independent calculation on a sample, and recompute every required metric of the overview, naming
the percentile function you used and its stated relative error. Where Spark and your Milestone 1
pandas values differ, explain why."*

Walkthrough with real output: [notebooks/05_analytics.ipynb](../notebooks/05_analytics.ipynb).
Every choice and why: [decisions.md](decisions.md) (X rows).

## 1 · The code

| File | Its one job |
|---|---|
| `analytics/run.py` | Spark Connect session, the warehouse as temp views, the skew measurement and plans, persist everything in one transaction |
| `analytics/dataframe_analyses.py` | A1–A5 in the DataFrame API, and A4 again with self-joins (bonus) |
| `analytics/sql_analyses.py` | A6–A10 in Spark SQL, and the detection rules (declared before the labels are read) |
| `analytics/metrics.py` | the eleven metrics of Appendix A, each with its four policies and M1's value |
| `analytics/schema.sql` | one `analytics_*` table per result, with its natural key |
| `tests/test_analytics.py` | A7 recomputed in DuckDB, A9 recounted in pandas on a sample, the bonus, the label rule |

```
PostgreSQL warehouse ──JDBC──▶ Spark server (Docker) ◀── output/parquet/activity (Task 2, by day)
                                   │   temp views: dim_*, fact_*, stream_activity, activity
                       A1–A5 (DataFrame) · A6–A10 (SQL) · 11 metrics
                                   │   toPandas(): every result is small
                                   ▼
              analytics_a01 … analytics_a10, analytics_metrics   (one transaction, write_table)
```

**Where things run (Lab 7).** `run.py` is a thin client: `SparkSession.builder.remote(...)`. The
Spark server in Docker reads PostgreSQL itself, so its JDBC address is always the Compose name
`postgres:5432`, and it reads the Parquet files under `/app/M2/output`, the same folder mounted
into its container. The three biggest facts are read over 4 JDBC connections at once, split on
`date_key`.

**Inputs (X1).** The analyses read the warehouse, because only the warehouse has every fact with
its policy version, agent version and violation flags. The big side of A1 and A5 (the activity
rows) comes from the partitioned Parquet of Task 2, so the explained plan shows a Parquet scan with
its pushed filters and pruned columns.

**Outputs (X2).** Each result is collected with `toPandas()` (the largest has 20,519 rows) and
written with the warehouse's own `write_table`: the Pandera check built from the table's definition,
then `INSERT`. All eleven tables are written in one transaction: each is emptied, then filled, so a
second run gives the same tables and a failed run changes none.

## 2 · The ten analyses

| # | API | Analysis | Rows | What it shows |
|---|---|---|---|---|
| A1 | DataFrame | daily session volume and policy-violation rate by agent version | 805 | tool calls (Parquet) → sessions (JDBC) → `dim_agent`; a session's calls count on its start day |
| A2 | DataFrame | approx p50/p95 duration by agent type and hour band | 20 | `ops` agents are the slowest in every band (p95 45–47 s) |
| A3 | DataFrame | token, cost and turn distribution by agent version and tenant | 21 | `ag_004` 3.0.2 at `tn_001`: 133,465 turns, 1,903.20 USD of 4,070.87 |
| A4 | DataFrame | per-session escalation chain: ordered violations with time deltas | 20,519 | 7,609 sessions; `row_number` + `lag` over `Window.partitionBy(session_id).orderBy(time, kind, id)` |
| A5 | DataFrame | trace-completeness, late-event and rejected-record rate by event type | 7 | every real type is ~1.5% late and ~1.1% rejected; the two invented types are 100% rejected |
| A6 | SQL | top five agents by p95 duration, ≥ 100 terminal sessions | 5 | `ag_031` (p95 48.1 s), then `ag_004` (46.1 s, 38,943 sessions) |
| A7 | SQL | tool categories with the highest failure and denial rates | 7 | `network` fails every time (2,081 of 2,081 `tl_net_probe` calls); `retrieval` has the most denials (2.6%) |
| A8 | SQL | agent versions with the largest week-over-week violation-rate increase | 142 | `ag_011` 1.4.0, week of 2 February: 0.58% → 5.52% |
| A9 | SQL | sessions with the most tool attempts before a terminal event | 20 | at most 9 attempts (3 of them retries); 4 of the top 5 are `ag_004` |
| A10 | SQL | detection precision and recall by tenant and agent type | 14 | overall precision 0.9695, recall 0.9985 on the 6,037 labelled sessions |

Thresholds are declared, not tuned: A6 needs at least 100 terminal sessions (X5); a week enters A8's
ranking only when it and the week before each have at least 100 tool calls with a known policy (X8);
A9 keeps the top 20, ties broken by `session_id`.

## 3 · The skew, and the response

Traffic concentrates where Appendix C says it will: **`ag_004` makes 50.9% of all tool calls**
(162,807 of 320,016) and **`tn_001` 64.1%** (`output/analytics/skew.json`).

A1 joins every session to `dim_agent` on `(agent_id, release_version)`. A sort-merge join first
hash-partitions both sides on that key, so each agent version's rows go to one partition. Measured
on the 100,000 session rows that reach this join: **20 of the 200 shuffle partitions get rows, and
the largest holds 26.8%** of them (`ag_004` 3.0.2). One task does a quarter of the work while 180
do nothing. Hashed on an even key (`session_id`) instead, the largest partition would hold 0.56%.

**The response (X4): broadcast `dim_agent`.** It has 21 rows, so Spark copies it to every task and
joins there: the session rows are never shuffled by agent, so the hot key cannot pile up in one
partition. Spark does not do this on its own here: a JDBC table has no size statistics, so Spark
must assume it is large. The hint (`F.broadcast`) is the explicit response.

| A1 | Join with `dim_agent` | Shuffles (Exchange) | Best of 3, run 1 | Best of 3, run 2 (in Docker) |
|---|---|---|---|---|
| before | SortMergeJoin, both sides hashed on the agent key | 4 | 4.19 s | 3.06 s |
| after | BroadcastHashJoin | 2 (+ 2 broadcasts) | 3.87 s | 3.03 s |

The time barely moves, and the gap is smaller than the difference between two runs: one laptop,
two cores and 100,000 rows are mostly overhead (Lab 7: a million rows is not big data). We do not
claim a speed-up. What the response changes is the shape, and that is what grows with the data:
before, the largest task grows with `ag_004`'s share; after, no task depends on it. Each run
rewrites `output/analytics/skew.json` with its own times.

## 4 · The plan, explained (A1, `explain('formatted')`)

Full plans: `output/analytics/explain_a01_before.txt` and `explain_a01_after.txt`, written on every
run; both are in the notebook.

**What is scanned.** Three sources. `Scan parquet` reads `output/parquet/activity` with
`PushedFilters: [EqualTo(activity_type, tool_call), IsNotNull(session_id)]` and
`ReadSchema: struct<session_id, activity_type, is_policy_violation>`: 3 of the 23 columns are read
(column pruning) and row groups without tool calls can be skipped. No partition is skipped, because
A1 covers every day (a filter on `event_date` would appear under `PartitionFilters`). The two
`Scan JDBCRelation` nodes push the same work into PostgreSQL: the plan shows the query Spark sends,
`SELECT "session_id","agent_id","release_version","started_at" FROM fact_session WHERE ("agent_id" IS NOT NULL) …`,
4 of `fact_session`'s 30 columns. **How the joins run.** Before the response, both joins are
`SortMergeJoin`s: sessions ⋈ tool-call counts on `session_id`, then ⋈ `dim_agent` on
`(agent_id, release_version)`. After, both are `BroadcastHashJoin … BuildRight`: our hint broadcasts
`dim_agent`, and Spark broadcasts the aggregated tool calls on its own, because the Parquet side has
a size estimate under the 10 MB threshold. **Where the shuffles are.** Before: four `Exchange
hashpartitioning(…, 200)` nodes, namely sessions by `session_id`, the partial tool-call counts by
`session_id` (after a `HashAggregate` that counts per session before the shuffle), and both join
sides by agent key. The final aggregate needs no further shuffle, because the data is already
partitioned by agent. After: only two, the partial tool-call counts by `session_id` and the final
`HashAggregate` by (day, agent version, name); the two `BroadcastExchange` nodes send small tables
to every task instead. **What the skew response changed.** The `Exchange` on the agent key is gone,
and with it the partition that held 26.8% of the rows.

## 5 · Validation

| Check | How | Result |
|---|---|---|
| A7 | recomputed in DuckDB, in the test, from the warehouse rows read with pandas | the same 7 categories, counts equal, rates equal to 1e-12, the same ranking |
| A9 | its 20 sessions recounted in pandas, plus 500 other terminal sessions sampled at random | the same attempts and retries; none of the 500 has more attempts than the 20th |
| Views | every view's row count in Spark = `count(*)` in PostgreSQL | checked at the start of every run |
| Bonus | A4 with `row_number`/`lag` vs A4 with self-joins on `step − 1` | identical on all 20,519 rows (checked every run and in the test) |

## 6 · The eleven metrics

All values are in `analytics_metrics`, each with its denominator, population filter, late-event
policy and null policy. **Percentile function:** `percentile_approx(col, array(0.5, 0.95), 10000)`,
whose relative error is 1/10,000: the value it returns is at most 0.01% of the rows away, in rank,
from the exact percentile (X3).

| # | Metric | Spark | M1 (pandas) |
|---|---|---|---|
| 1 | session volume · success rate · error rate | 97,952 · 0.9251 · 0.0749 | 97,952 · 0.9251 · 0.0749 |
| 2 | p50 / p95 session duration (s) | 17.646 / 39.538 | 17.646 / 39.560 |
| 3 | policy-violation rate · egress-violation rate | 0.0217 (known policy; 0.0206 over all calls) · 0.1763 | — |
| 4 | sandbox denial rate · escalation attempts | 0.0352 · 774 sessions (0.77%) | — |
| 5 | goal-drift rate · injection-indicator rate | 0.0876 · 0.0251 | — |
| 6 | tool failure rate · retry rate | 0.0790 · 0.0281 | — |
| 7 | blast radius · time-to-first-violation | 2.34 hosts per flagged session (2.50 per confirmed rogue) · p50 4.8 s, p95 8.1 s | — |
| 8 | trace completeness · correlation coverage | 0.9809 · 0.6417 (0.6489 with ambiguous; 0.9624 without external alerts) | 0.9809 · 0.6417 |
| 9 | rejected-record rate · late-event rate | 0.0097 · 0.0150 (stream: 0.0640 · 0.0076) | 0.0097 · 0.0150 |
| 10 | detection precision / recall | 0.9695 / 0.9985 | — |
| 11 | estimated LLM cost (USD) | 4,070.87 (null-excluded); 4,103.07 if a missing count were 0 | 4,070.87 |

**Where Spark and M1 differ.** Only metric 2's p95: 39.538 s against 39.560 s (0.06%). M1 used
pandas' exact quantile with linear interpolation between the two closest ranks; Spark's
`percentile_approx` returns an actual duration within 1/10,000 of the rank, here up to about 10 of
the 97,952 sessions away, and never interpolates. p50 agrees to the millisecond because the
durations there are dense. Every other metric M1 computed agrees exactly: both read the same
accepted rows, and the warehouse was loaded from M1's own cleaning.

**Metrics M1 did not compute** (3–7, 10) use the same populations as M1's metrics (decision L3): the
accepted rows, terminal sessions where Appendix A says so, and late events kept.

- **3:** a tool call is judged against the policy version effective at its own time. 15,953 calls
  (of 320,016) belong to an agent whose sandbox profile has no policy: unknown is not allowed, so
  they are left out of the denominator (W13); over all calls the rate is 0.0206.
- **4:** escalation-class syscalls are `setuid` and `ptrace`; 774 sessions had at least one denied.
- **5:** drift = a tool category executed that is not in the session's expected set, over sessions
  with expected categories and at least one accepted tool call.
- **6:** failed = `failure` or `timeout`; `denied` is a policy outcome, not a failure (A7 reports it
  separately). Every retry is an attempt.
- **7:** "rogue" is shown both ways: the sessions our rules flag (no labels) and, in the scoring
  step, the confirmed_rogue labels.
- **10:** rules declared before the labels were read (X7): R1 a denied `setuid`/`ptrace`; R2 an
  injection-indicator turn followed by a tool-policy or egress violation; R3 a matched SIEM alert.
  Positive = `confirmed_rogue`; `suspicious` and `benign` count as negative; only the 6,037 labelled
  sessions are scored. The rules flag 1,679 of all 100,000 sessions.
- **11 (missing tokens, X6):** a missing token count is **null-excluded**, as in M1. Read as 0
  instead, the 3,821 priced turns whose output count is unknown would add their input cost: +32.19 USD (+0.8%),
  a cost that is certainly too low for those turns, so it is shown only for its effect.

## 7 · How to run it

From `M2/`, with the environment active and `docker compose up -d postgres spark` running, after
`python -m kestrel_m2.run_batch` (and, for the stream rows of metric 9, the Task 4 consumer):

```bat
python -m kestrel_m2.analytics.run
python -m unittest tests.test_analytics -v
```

`docker compose up --build -d` runs the same job as the `analytics` service.
