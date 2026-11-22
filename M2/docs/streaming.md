# Task 4 · Streaming

The brief: *"Replay `stream_events.json` at a fixed pace, terminating on EOS, into the topic layout
of Appendix B … raw, curated, and rejected topics, keyed by `session_id`, at-least-once with
offsets committed after the write."* The consumer validates each message with the Lab 4 Pydantic
model, normalises identifiers and timestamps, deduplicates, routes invalid records to
`fact_rejected_record` with exactly one enum reason, and writes accepted records to the curated
topic and table. Tested by starting the consumer after the producer has finished. No raw prompt
or response text on the stream.

Walkthrough with real output: [notebooks/04_streaming.ipynb](../notebooks/04_streaming.ipynb).
Every choice and why: [decisions.md](decisions.md) (K rows).

## 1 · The code

| File | Its one job |
|---|---|
| `streaming/producer.py` | replay `stream_events.json` into the raw topic at a fixed pace, then EOS on every partition |
| `streaming/curate.py` | one message in, a decision out: accepted (a curated event) or rejected with one reason |
| `streaming/consumer.py` | read the raw topic, decide every message, write the result, then commit the offsets |
| `streaming/windows.py` | bonus: Spark reads the curated topic, one-minute tumbling windows per tenant |
| `warehouse/schema.sql` | `stream_activity`, the curated table |
| `tests/test_streaming.py` | the rules on hand-made messages; the whole feed against M1's batch rules |

```
stream_events.json ──producer──▶ kestrel.agent.events (raw, 3 partitions, key session_id)
                                        │
                                    consumer ── curate.py: door → normalise → dedup → watermark → orphans
                                   ┌────┴─────────────────────────┐
                        accepted   ▼                              ▼   rejected (one reason)
        kestrel.agent.events.curated + stream_activity    kestrel.agent.events.rejected + fact_rejected_record
                   │                                      then: commit the offsets
                windows.py (Spark): tenant × 1-minute window
```

## 2 · EOS

A real stream never ends; a replayed file does. The last element of `stream_events.json` is not
an event but a **control record**, `{"event_type": "EOS", "event_time": …, "producer_id": "replay-1"}`:
*end of stream*. The producer sends it last, **once to each partition** (a keyed message would
reach only one), and stops. The consumer stops once EOS has arrived on every partition it reads.
EOS is validated with Task 1's `EosRecord` and is never counted as an accepted or rejected record.

## 3 · The producer

| Part | Rule |
|---|---|
| value | the element as JSON, **without `stated_goal`**. It is the agent's goal in its own words: free text, the one field that is not metadata or an indicator. An element that is broken JSON text in the file is sent as that text, so the consumer can reject it |
| key | `session_id`; for broken text, the `session_id` found in it. Kafka hashes the key to a partition, so a session stays in one partition, in file order |
| headers | `source_file` and `source_line` (position in the array, from 1): the pointer back to the raw file that `stream_activity` and `fact_rejected_record` keep |
| pace | message *n* leaves at *n* / `STREAM_RATE` seconds; default 50 a second, about 3 minutes |
| delivery | `acks=all`, idempotent producer: a retry inside the producer never writes a message twice |

## 4 · The consumer: one message at a time

| Step | What | Fails as |
|---|---|---|
| parse | bytes → JSON object | `UNPARSEABLE_RECORD` |
| door | Task 1's `StreamEvent` (Pydantic), as in the batch; a door failure that also names an unknown agent or tenant gets that higher reason | `reason_for()` of the errors |
| normalise | M1's rules for `agent_activity.parquet`, with M1's parsers: UTC times (ISO, epoch ms, day-first), lateness, `v` prefix, tenant and tool aliases, `succeeded` and missing statuses, flipped signs. Every repair is flagged in `quality_flags` | |
| check | M1's reasons: unknown agent version or tenant, malformed timestamp, missing status or model, numeric ranges, references, value lists, agent version not running at the event's time | that reason |
| dedup | an `event_id` already decided (accepted or rejected) | `DUPLICATE_EVENT_ID` |
| watermark | `event_time` more than 60 s older than the newest accepted `event_time` of its partition | `LATE_BEYOND_WATERMARK` |
| orphans | a non-start event needs an accepted `session.start` (see below) | `ORPHAN_EVENT` |

Several reasons apply → the first in the enum's priority order (`first_reason`), as in Task 1.
The references (tenants and aliases, agent versions and their validity, tools, tool aliases,
priced models, the status rules) come from the batch's silver tables, read once at start.

**An event that arrives before its start waits.** In this feed a `session.start` can be ingested a
fraction of a second after its session's first turn (38 events in 34 sessions). The turn reaches
Kafka first, but it is not an orphan. So a non-start event whose session has no accepted start
yet is held. It is decided normally when its start is accepted. It is rejected as `ORPHAN_EVENT`
when the partition's watermark passes its `event_time`, or at EOS. An event the watermark has
already passed doesn't wait: it is `LATE_BEYOND_WATERMARK`.

**The watermark is per partition.** A partition holds a fixed set of sessions in file order, so the
newest `event_time` seen in that partition is the same whether the consumer reads live or late,
fast or slow. A watermark over all three partitions would depend on how the client interleaves
them.

## 5 · Write, then commit: at-least-once

Per batch of up to 500 messages: decide every message → send the accepted events to the curated
topic and the rejects to the rejected topic, and wait until Kafka has them (`flush`) → write
`stream_activity` and `fact_rejected_record` in **one transaction**, with the warehouse's own
`write_table` (the Pandera check from the table definition, then `INSERT … ON CONFLICT DO
NOTHING`) → **only then** commit the offsets, synchronously (`enable.auto.commit=false`).

- A crash before the commit means the batch is read again. A message whose `source_line` is already
  in the warehouse is skipped, so a message is never written twice. Checked by failing the 4th commit
  on purpose and restarting: the same 9,574 decisions, line for line.
- The offset is never committed past a message that is still **waiting** for its start, so a
  restart reads that message again too.
- What the consumer remembers (decided `event_id`s, accepted session starts, newest `event_time`
  per partition) is read back from the warehouse at start.
- The curated topic may hold a message twice after a crash (at-least-once). `windows.py` drops
  such copies with `dropDuplicatesWithinWatermark(['event_id'])`.

## 6 · The late-start test

The producer runs to EOS with no consumer running. Then:

| Consumer | `auto.offset.reset` | Read | Why |
|---|---|---|---|
| a new group | `latest` | **0 messages**, no error; it stops after the idle timeout | a group with no committed offset starts at the end of each partition: it only sees messages written after it joined, and the producer had already finished |
| `datahawk-consumer` (new) | `earliest` | **all 9,577** (9,574 events + 3 EOS); stops at EOS | a group with no committed offset starts at offset 0: everything Kafka keeps |
| `datahawk-consumer` again | `earliest` | 0 | the group's committed offsets win; `auto.offset.reset` only applies to a partition the group has never committed |
| another new group | `earliest` | all 9,577, of which 9,574 already in the warehouse | reading deletes nothing (Lab 7); the warehouse gains no row |

`auto.offset.reset=latest` is the trap from Lab 7: a consumer that starts late reads nothing, and
nothing tells you. The consumer uses `earliest`.

## 7 · Results on the feed

| | Records |
|---|---|
| events in `stream_events.json` (EOS not counted) | 9,574 |
| accepted → `stream_activity` and the curated topic | 8,961 |
| rejected → `fact_rejected_record` and the rejected topic | 613 |

| Reason | Records | What it was |
|---|---|---|
| `LATE_BEYOND_WATERMARK` | 103 | `event_time` more than 60 s behind its partition, among them all 34 day-first times, each reading `01/04/2026 00:10:08` and ingested minutes later |
| `ORPHAN_EVENT` | 96 | events of 70 sessions with no readable `session.start` in the feed (3 of those starts are among the cut-off texts) |
| `UNKNOWN_AGENT_ID` | 68 | `ag_999`, `ag_321` |
| `UNKNOWN_TENANT_ID` | 68 | `tn_777` |
| `INVALID_EVENT_TYPE` | 68 | `agent.telepathy`, `llm.thought` |
| `UNPARSEABLE_RECORD` | 68 | elements that are cut-off JSON text |
| `DUPLICATE_EVENT_ID` | 66 | a second copy of an `event_id` |
| `SCHEMA_VIOLATION` | 43 | status `fine` |
| `MALFORMED_TIMESTAMP` | 33 | an impossible `event_time`: `2026-04-31T00:00:00Z` |

Accepted late (more than 10 s, up to 60 s): 68 events, `is_late = true`. Repairs, all flagged:
epoch-ms times 179, derived statuses 66, `succeeded` statuses 24, flipped token signs 38, negative
retries nulled 30, legacy tool names 5.

**Compared with M1's batch rules** (the door, then `clean_activity`, on the same 9,506 JSON
records): 9,363 get the same decision. The 143 others are stream-only rules: 102 + 1
`LATE_BEYOND_WATERMARK` (the batch has no watermark; one of them would have been a batch orphan),
and 40 turns that arrived without a `status`. M1 derives a status from the frame it cleans: in the
batch every turn is `ok`, so a missing turn status becomes `ok`. In the stream file, 43 invalid
`fine` statuses (rejected anyway) break that rule, so M1 run on the stream would reject these 40.
The consumer learns the rule once, from the accepted batch data, and accepts them.

## 8 · Bonus: watermark and window

The 60 s watermark on `event_time` is the consumer's `LATE_BEYOND_WATERMARK` (section 4); the
notebook shows a caught record: `event_time` 00:10:08, ingested 00:17:25, while the newest
accepted event of its partition was 00:17:22, so the watermark stood at 00:16:22.

`windows.py` computes the tumbling one-minute window per tenant from the **curated** topic in
Spark Structured Streaming: `withWatermark('event_time', '60 seconds')`,
`dropDuplicatesWithinWatermark(['event_id'])`, then `groupBy(window(event_time, '1 minute'),
tenant_id)` with the count of events and of denied tool calls. It runs with
`trigger(availableNow=True)` into the memory sink (complete mode) and saves
`output/stream/tenant_minute.csv`. Every window equals the same count in SQL over
`stream_activity`.

**How the window handles late data.** A record more than 60 s behind never reaches the curated
topic: the consumer rejected it, with its reason, in `fact_rejected_record`. A record late by up to
60 s is on the topic and is counted in the window of its `event_time`, not of its arrival, so that
window's row is updated. In append or update mode Spark would also mark every window that ends
before the watermark as final and forget its state. A longer watermark would reject fewer
records, but windows would become final later and more state would stay in memory.

## 9 · How to run it

From `M2/`, with the environment active and `docker compose up -d postgres kafka kafka-init spark`
running, after `python -m kestrel_m2.run_batch`:

```bat
python -m kestrel_m2.streaming.producer
python -m kestrel_m2.streaming.consumer --group late-test --offset-reset latest
python -m kestrel_m2.streaming.consumer
python -m kestrel_m2.streaming.windows
```

`docker compose up --build -d` runs the same jobs as the `producer`, `consumer` and `windows`
services. `docker compose down -v` empties the topics and the database for a fresh run.
