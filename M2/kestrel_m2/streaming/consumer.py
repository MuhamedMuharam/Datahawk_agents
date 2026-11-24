"""Read the raw topic, decide every message, write the result, then commit the offsets (Task 4).

    python -m kestrel_m2.streaming.consumer                                   group datahawk-consumer
    python -m kestrel_m2.streaming.consumer --group late-test --offset-reset latest   the late-start test

The loop, until EOS has arrived on every partition (or nothing arrives for --idle-timeout seconds):
  1 read     up to 500 messages from kestrel.agent.events
  2 decide   curate.Curator: validate (Task 1's StreamEvent), normalise, dedup, watermark, orphans
  3 write    accepted -> the curated topic and stream_activity; rejected (one reason) -> the rejected
             topic and fact_rejected_record. The topics are flushed first, then both tables are
             written in one transaction with the warehouse's own write_table (Pandera check, then
             INSERT ... ON CONFLICT DO NOTHING)
  4 commit   only now, and synchronously (enable.auto.commit is off): at-least-once. If the process
             dies before this, the batch is read again; a message whose line is already in the
             warehouse is skipped, so it is never written twice. A message still waiting for its
             session.start is not committed past, so it is read again too.
What the consumer remembers (decided event_ids, accepted session starts, newest event time per
partition) is read back from the warehouse at start, so a restarted consumer carries on.
"""
import argparse
import json
import time
from collections import Counter

import pandas as pd
from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from sqlalchemy import create_engine, text

from kestrel_clean import integrate
from kestrel_m2 import config
from kestrel_m2.beyond_tables.catalog import sha256
from kestrel_m2.warehouse import dimensions as dims, facts
from kestrel_m2.warehouse.load import SCHEMA, json_value, write_table
from .curate import Curator, References

BATCH = 500


class Warehouse:
    """What the consumer reads from and writes to PostgreSQL."""

    def __init__(self, engine):
        self.engine = engine
        with engine.begin() as connection:
            connection.exec_driver_sql(SCHEMA.read_text())   # creates stream_activity if it is missing
            self.source_file_id = connection.execute(
                text('SELECT source_file_id FROM dim_source_file WHERE path = :path AND sha256 = :sha'),
                {'path': config.STREAM_FILE, 'sha': sha256(config.DATA_DIR / config.STREAM_FILE)}).scalar()
            self.agents = pd.read_sql_query(
                'SELECT agent_id, release_version, agent_sk, sandbox_profile_id FROM dim_agent', connection)
            self.date_keys = set(pd.read_sql_query('SELECT date_key FROM dim_date', connection).date_key)
        if self.source_file_id is None:
            raise SystemExit(f'{config.STREAM_FILE} is not in dim_source_file: run python -m kestrel_m2.run_batch first')
        self.policies = pd.read_parquet(config.OUTPUT_DIR / 'silver' / 'policies.parquet')

    def restore(self, curator):
        """Load what earlier runs decided into the curator; returns the lines already written."""
        with self.engine.connect() as connection:
            accepted = pd.read_sql_query(
                'SELECT event_id, session_id, event_type, agent_id, release_version, tenant_id, '
                'event_time_utc, kafka_partition, source_line FROM stream_activity', connection)
            rejected = pd.read_sql_query(
                text('SELECT record_id, source_line FROM fact_rejected_record WHERE source_file_id = :id'),
                connection, params={'id': self.source_file_id})
        curator.decided |= set(accepted.event_id) | (set(rejected.record_id) - {''})
        starts = accepted.loc[accepted.event_type.eq('session.start')]
        curator.sessions.update(starts.set_index('session_id')[['agent_id', 'release_version', 'tenant_id']]
                                .to_dict('index'))
        curator.newest.update(accepted.groupby('kafka_partition').event_time_utc.max().to_dict())
        return set(accepted.source_line) | set(rejected.source_line)

    def write(self, curator, decisions):
        """Both tables in one transaction; a failed check rolls back both and stops the consumer."""
        accepted = [d for d in decisions if d.reason is None]
        rejected = [d for d in decisions if d.reason is not None]
        curated = self.curated_rows(accepted) if accepted else None
        rejects = self.rejected_rows(curator, rejected) if rejected else None
        times = pd.concat([f.event_time_utc for f in (curated, rejects) if f is not None])
        with self.engine.begin() as connection:
            cursor = connection.connection.driver_connection.cursor()
            cursor.execute("SET LOCAL TIME ZONE 'UTC'")
            if set(facts.keys_of(times)[0]) - self.date_keys:    # a day dim_date does not have yet
                days = dims.dim_date(times)
                write_table(cursor, 'dim_date', days)
                self.date_keys |= set(days.date_key)
            if curated is not None:
                write_table(cursor, 'stream_activity', curated, on_conflict='nothing')
            if rejects is not None:
                write_table(cursor, 'fact_rejected_record', rejects, on_conflict='nothing')

    def curated_rows(self, decisions):
        """Curated events + the warehouse keys every fact carries (agent_sk, policy, date, source)."""
        rows = pd.DataFrame([{**d.event, 'source_line': d.line, 'kafka_partition': d.partition,
                              'kafka_offset': d.offset} for d in decisions])
        rows = rows.merge(self.agents, on=['agent_id', 'release_version'], how='left', validate='many_to_one')
        rows['policy_version_applied'] = integrate._effective_version(
            rows.sandbox_profile_id, rows.event_time_utc, self.policies)       # M1's function, as in facts.py
        rows['date_key'], rows['time_key'] = facts.keys_of(rows.event_time_utc)
        rows['source_file_id'] = self.source_file_id
        return rows

    def rejected_rows(self, curator, decisions):
        """Rejected messages in the batch's shape, then the batch's own fact_rejected_record()."""
        rejects = pd.DataFrame({
            'source_file': config.STREAM_FILE,
            'source_line': [d.line for d in decisions],
            'record_id': [record_id(d.payload) for d in decisions],
            'reason': [d.reason for d in decisions],
            'raw_payload': [json.dumps(d.payload) for d in decisions],
        })
        sessions = pd.DataFrame([{'session_id': s, **v} for s, v in curator.sessions.items()],
                                columns=['session_id', 'agent_id', 'release_version', 'tenant_id'])
        return facts.fact_rejected_record({'rejects': rejects, 'policies': self.policies}, sessions,
                                          self.agents, {config.STREAM_FILE: self.source_file_id})

    def reconcile(self):
        """Events of stream_events.json in the warehouse: curated + rejected (EOS is not an event)."""
        with self.engine.connect() as connection:
            curated = connection.execute(text('SELECT count(*) FROM stream_activity')).scalar()
            rejected = connection.execute(text('SELECT count(*) FROM fact_rejected_record WHERE source_file_id = :id'),
                                          {'id': self.source_file_id}).scalar()
            in_file = connection.execute(text('SELECT row_count FROM dim_source_file WHERE source_file_id = :id'),
                                         {'id': self.source_file_id}).scalar() - 1
        return curated, rejected, in_file


def record_id(payload):
    event_id = payload.get('event_id') if isinstance(payload, dict) else None
    return event_id if isinstance(event_id, str) else ''


def line_of(message):
    return int(dict(message.headers() or [])['source_line'])


def publish(producer, decisions):
    """Send the decisions to the curated and rejected topics and wait until Kafka has them all."""
    failures = []
    for d in decisions:
        key = (d.event or d.payload).get('session_id') if isinstance(d.payload, dict) else None
        if d.reason is None:
            topic, value = config.CURATED_TOPIC, {**d.event, 'source_file': config.STREAM_FILE, 'source_line': d.line}
        else:
            topic, value = config.REJECTED_TOPIC, {'source_file': config.STREAM_FILE, 'source_line': d.line,
                                                   'record_id': record_id(d.payload), 'reason': d.reason,
                                                   'raw_payload': d.payload}
        producer.produce(topic, json.dumps(json_value(value)), key=key if isinstance(key, str) else None,
                         on_delivery=lambda error, _: failures.append(error) if error else None)
    producer.flush()
    if failures:
        raise KafkaException(failures[0])


def commit(consumer, messages, held):
    """Commit, per partition, the offset after the last message read, but never past a waiting one."""
    after = {}
    for m in messages:
        after[m.partition()] = max(after.get(m.partition(), 0), m.offset() + 1)
    offsets = [TopicPartition(config.RAW_TOPIC, p, min(offset, held.get(p, offset))) for p, offset in after.items()]
    consumer.commit(offsets=offsets, asynchronous=False)


def run(group=config.CONSUMER_GROUP, offset_reset='earliest', idle_timeout=30.0):
    """Consume until every partition has sent EOS or nothing arrives for idle_timeout seconds."""
    engine = create_engine(config.DATABASE_URL)
    warehouse = Warehouse(engine)
    curator = Curator(References.from_silver())
    written = warehouse.restore(curator)
    consumer = Consumer({'bootstrap.servers': config.KAFKA_BOOTSTRAP, 'group.id': group,
                         'auto.offset.reset': offset_reset, 'enable.auto.commit': False})
    producer = Producer({'bootstrap.servers': config.KAFKA_BOOTSTRAP, 'acks': 'all', 'enable.idempotence': True})
    consumer.subscribe([config.RAW_TOPIC])
    counts, reasons = Counter(), Counter()
    started = last_message = time.monotonic()
    print(f'Consumer {group!r} (auto.offset.reset={offset_reset}) reading {config.RAW_TOPIC}', flush=True)
    try:
        while True:
            messages = consumer.consume(num_messages=BATCH, timeout=1.0)
            for m in messages:
                if m.error() is not None:
                    raise KafkaException(m.error())
            if messages:
                decisions = []
                for m in messages:                                     # 2 decide, in partition order
                    counts['read'] += 1
                    if line_of(m) in written:
                        counts['already in the warehouse'] += 1
                        continue
                    decisions += curator.receive(m.value(), m.partition(), m.offset(), line_of(m))
                if decisions:                                          # 3 write
                    publish(producer, decisions)
                    warehouse.write(curator, decisions)
                    written |= {d.line for d in decisions}
                    reasons.update(d.reason or 'accepted' for d in decisions)
                commit(consumer, messages, curator.held_offsets())     # 4 commit, after the write
                last_message = time.monotonic()                        # idle time counts from here, not
                                                                       # from when the batch arrived
            partitions = {tp.partition for tp in consumer.assignment()}
            if partitions and partitions <= curator.ended:
                counts['stopped at EOS'] = 1
                break
            if time.monotonic() - last_message > idle_timeout:
                counts['stopped after idle seconds'] = idle_timeout
                break
    finally:
        consumer.close()                                               # auto-commit is off: commits nothing
        engine.dispose()

    waiting = sum(map(len, curator.waiting.values()))
    print(f'Read {counts["read"]:,} messages in {time.monotonic() - started:.0f} s; '
          f'{counts["already in the warehouse"]:,} were already in the warehouse; {waiting} still waiting.')
    print('Decided now:', dict(reasons.most_common()) or 'nothing')
    curated, rejected, in_file = warehouse.reconcile()
    status = 'OK' if curated + rejected == in_file else 'NOT YET'
    print(f'Warehouse: {curated:,} curated + {rejected:,} rejected = {curated + rejected:,} of the '
          f'{in_file:,} events in {config.STREAM_FILE} [{status}]', flush=True)
    return counts, reasons


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--group', default=config.CONSUMER_GROUP, help='consumer group id')
    parser.add_argument('--offset-reset', choices=['earliest', 'latest'], default='earliest',
                        help='where a NEW group starts reading (auto.offset.reset)')
    parser.add_argument('--idle-timeout', type=float, default=30.0, help='stop after this many seconds with no message')
    args = parser.parse_args()
    run(args.group, args.offset_reset, args.idle_timeout)


if __name__ == '__main__':
    main()
