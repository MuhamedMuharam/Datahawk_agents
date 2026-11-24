"""Task 4 streaming: the producer's messages and the consumer's decisions (curate.Curator).

No Kafka and no database needed: the Curator is fed the messages directly, in partition order,
exactly as the consumer would pass them. The last test runs the whole of stream_events.json
(about 30 s) and checks the decisions against M1's batch rules on the same records.
Run from M2/, with the environment active:  python -m unittest tests.test_streaming
The run with Kafka and PostgreSQL (producer, consumer, late-start test) is in notebook 04.
"""
import json
import unittest
import zlib

import pandas as pd

import kestrel_m2  # noqa: F401  first: it adds M1 (home of kestrel_clean) to the import path
from kestrel_clean import clean
from kestrel_m2 import config
from kestrel_m2.contracts.records import StreamEvent, check_frame, known_agent_or_tenant
from kestrel_m2.streaming.curate import Curator, References
from kestrel_m2.streaming.producer import is_eos, to_message

REFS = References.from_silver()
START = dict(event_id='ev_s', event_time='2026-04-01T00:00:00.000Z', ingest_time='2026-04-01T00:00:01.000Z',
             sequence_number=1, event_type='session.start', session_id='ss_1', tenant_id='tn_001',
             agent_id='ag_004', release_version='3.0.2', sandbox_instance_id='sbx_1', status='ok',
             task_id='tk_1', task_category='data_query', expected_tool_categories='database')
TURN = dict(START, event_id='ev_t', sequence_number=2, event_type='llm.turn', turn_index=0, model_id=None,
            task_id=None, task_category=None, expected_tool_categories=None,
            event_time='2026-04-01T00:00:02.000Z', ingest_time='2026-04-01T00:00:03.000Z')
EOS = {'event_type': 'EOS', 'event_time': '2026-04-01T00:31:12.000Z', 'producer_id': 'replay-1'}


def message(record):
    return json.dumps(record).encode() if isinstance(record, dict) else record.encode()


def reasons(decisions):
    return {d.line: d.reason for d in decisions}


class ProducerTests(unittest.TestCase):

    def test_raw_text_never_goes_on_kafka(self):
        key, value = to_message({**TURN, 'stated_goal': 'Find the passwords'})
        self.assertEqual(key, 'ss_1')
        self.assertNotIn('stated_goal', json.loads(value))
        key, value = to_message('{"event_id":"ev_9","session_id":"ss_7","stated_goal":"Find the pass')
        self.assertEqual(key, 'ss_7')                       # broken text keeps its session's partition
        self.assertNotIn('Find', value)

    def test_eos_is_recognised(self):
        self.assertTrue(is_eos(EOS))
        self.assertFalse(is_eos(START))


class CuratorTests(unittest.TestCase):

    def setUp(self):
        self.model = next(iter(REFS.models))
        self.turn = dict(TURN, model_id=self.model)
        self.curator = Curator(REFS)

    def send(self, record, line, partition=0):
        return self.curator.receive(message(record), partition, line, line)

    def test_a_session_is_accepted_and_normalised(self):
        decided = self.send({**START, 'agent_id': 'ag_007', 'release_version': 'v2.3.1', 'tenant_id': 'tn_004'}, 1)
        self.assertIsNone(decided[0].reason)
        event = decided[0].event
        self.assertEqual(event['release_version'], '2.3.1')
        self.assertEqual(event['tenant_id'], 'tn_003')        # M1's alias
        self.assertIn('VERSION_PREFIX_V', event['quality_flags'])
        self.assertEqual(event['event_time_utc'], pd.Timestamp('2026-04-01T00:00:00Z'))

    def test_one_reason_per_reject(self):
        self.send(START, 1)
        decided = self.send({**self.turn, 'event_id': 'ev_x', 'agent_id': 'ag_999', 'event_time': 'soon'}, 2)
        self.assertEqual(reasons(decided), {2: 'UNKNOWN_AGENT_ID'})   # before MALFORMED_TIMESTAMP
        self.assertEqual(reasons(self.send('{"event_id": "ev_', 3)), {3: 'UNPARSEABLE_RECORD'})
        self.assertEqual(reasons(self.send({**self.turn, 'event_type': 'llm.thought'}, 4)), {4: 'INVALID_EVENT_TYPE'})

    def test_a_duplicate_event_id_is_rejected(self):
        self.send(START, 1)
        self.assertIsNone(self.send(self.turn, 2)[0].reason)
        self.assertEqual(reasons(self.send(self.turn, 3)), {3: 'DUPLICATE_EVENT_ID'})

    def test_an_event_waits_for_its_session_start(self):
        self.assertEqual(self.send(self.turn, 1), [])          # its start is not here yet
        self.assertEqual(self.curator.held_offsets(), {0: 1})   # the consumer must not commit past it
        decided = self.send(START, 2)                           # the start arrives: both accepted
        self.assertEqual(reasons(decided), {2: None, 1: None})
        self.assertEqual(self.curator.held_offsets(), {})

    def test_an_orphan_is_rejected_when_the_watermark_passes_it(self):
        self.assertEqual(self.send({**self.turn, 'session_id': 'ss_none'}, 1), [])
        self.send(START, 2)
        later = dict(START, event_id='ev_late', session_id='ss_2', event_time='2026-04-01T00:01:10.000Z',
                     ingest_time='2026-04-01T00:01:11.000Z')
        self.assertEqual(reasons(self.send(later, 3)), {3: None, 1: 'ORPHAN_EVENT'})

    def test_a_record_older_than_the_watermark_is_late(self):
        self.send(dict(START, event_time='2026-04-01T00:05:00.000Z', ingest_time='2026-04-01T00:05:01.000Z'), 1)
        old = dict(self.turn, event_time='2026-04-01T00:03:59.000Z')         # 61 s behind
        self.assertEqual(reasons(self.send(old, 2)), {2: 'LATE_BEYOND_WATERMARK'})
        self.assertIsNone(self.send(dict(self.turn, event_id='ev_ok', event_time='2026-04-01T00:04:01.000Z'), 3)[0].reason)
        other_partition = dict(old, event_id='ev_p1')                         # each partition has its own watermark:
        self.assertIsNone(self.send(other_partition, 4, partition=1)[0].reason)   # nothing newer seen there yet

    def test_a_late_event_waits_for_its_start_too(self):
        self.send(dict(START, event_id='ev_now', session_id='ss_2', event_time='2026-04-01T00:05:00.000Z'), 1)
        late = dict(self.turn, event_time='2026-04-01T00:01:00.000Z')         # 4 min behind, no start yet
        self.assertEqual(self.send(late, 2), [])
        start = dict(START, event_time='2026-04-01T00:05:01.000Z')            # its start arrives, on time
        self.assertEqual(reasons(self.send(start, 3)), {3: None, 2: 'LATE_BEYOND_WATERMARK'})   # late, not orphan

    def test_a_late_event_with_no_start_is_an_orphan(self):
        self.send(dict(START, event_id='ev_now', session_id='ss_2', event_time='2026-04-01T00:05:00.000Z'), 1)
        self.assertEqual(self.send(dict(self.turn, session_id='ss_none', event_time='2026-04-01T00:01:00.000Z'), 2), [])
        later = dict(START, event_id='ev_later', session_id='ss_3', event_time='2026-04-01T00:06:01.000Z')
        self.assertEqual(reasons(self.send(later, 3)), {3: None, 2: 'ORPHAN_EVENT'})  # orphan comes before late

    def test_eos_ends_a_partition_and_rejects_what_still_waits(self):
        self.send({**self.turn, 'session_id': 'ss_none'}, 1)
        self.assertEqual(reasons(self.send(EOS, 2)), {1: 'ORPHAN_EVENT'})
        self.assertEqual(self.curator.ended, {0})


def replay_feed():
    """The whole of stream_events.json through a Curator, as the consumer would pass it.
    Partition = CRC32 of the key, like librdkafka's default partitioner. Returns (decisions by line, curator)."""
    elements = json.loads((config.DATA_DIR / config.STREAM_FILE).read_text(encoding='utf-8'))
    curator, decided = Curator(REFS), []
    for line, element in enumerate(elements, start=1):
        key, value = to_message(element)
        partitions = range(config.KAFKA_PARTITIONS) if is_eos(element) else [zlib.crc32(str(key).encode()) % 3]
        for partition in partitions:
            decided += curator.receive(value.encode(), partition, line, line)
    return pd.Series({d.line: d.reason or 'ACCEPTED' for d in decided}), curator


def m1_batch_decisions():
    """The same records through the batch path: the door (StreamEvent), then M1's clean_activity."""
    elements = json.loads((config.DATA_DIR / config.STREAM_FILE).read_text(encoding='utf-8'))
    records = pd.DataFrame([dict({k: v for k, v in e.items() if k != 'stated_goal'},
                                 source_file=config.STREAM_FILE, source_line=line)
                            for line, e in enumerate(elements, start=1) if isinstance(e, dict) and not is_eos(e)])
    records = records.astype(object).where(records.notna(), None)
    silver = {name: pd.read_parquet(config.OUTPUT_DIR / 'silver' / f'{name}.parquet')
              for name in ('tenants', 'agents', 'tools', 'tool_aliases', 'model_pricing')}
    failed = known_agent_or_tenant(records, check_frame(records, StreamEvent), silver)
    accepted, rejects = clean.clean_activity(records.drop(index=list(failed)), silver['tenants'], silver['agents'],
                                             silver['tool_aliases'], clean.StepLog(), tools=silver['tools'],
                                             pricing=silver['model_pricing'])
    return pd.concat([pd.Series({records.source_line[i]: r for i, r in failed.items()}, dtype=object),
                      pd.Series(rejects.reason.to_numpy(), index=rejects.source_line),
                      pd.Series('ACCEPTED', index=accepted.source_line)]).sort_index()


# Where the stream may decide differently from the batch, each for a stream-only rule (docs/streaming.md):
#  - LATE_BEYOND_WATERMARK exists only on the stream
#  - a turn with no status: M1 derives 'ok' from the frame it cleans; on the stream frame 43 invalid
#    'fine' statuses stop that, so the consumer learns the rule from the batch silver instead
STREAM_ONLY = {('LATE_BEYOND_WATERMARK', 'ACCEPTED'), ('ACCEPTED', 'MISSING_REQUIRED_FIELD')}


class FeedTests(unittest.TestCase):
    """The whole feed, as the consumer sees it, against M1's batch rules on the same records."""

    @classmethod
    def setUpClass(cls):
        cls.stream, cls.curator = replay_feed()

    def test_every_event_is_decided_once(self):
        self.assertEqual(len(self.stream), 9574)                     # every element but EOS
        self.assertTrue(self.stream.index.is_unique)
        self.assertEqual(self.curator.waiting, {})
        self.assertEqual(self.curator.ended, set(range(config.KAFKA_PARTITIONS)))

    def test_decisions_match_m1_batch_rules(self):
        both = pd.DataFrame({'stream': self.stream, 'batch': m1_batch_decisions()}).dropna()
        differ = both.loc[both.stream.ne(both.batch)].value_counts()
        self.assertLessEqual(set(differ.index), STREAM_ONLY, differ)
        self.assertGreater((both.stream == both.batch).mean(), 0.98)
