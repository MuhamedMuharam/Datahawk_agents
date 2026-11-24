"""Replay stream_events.json into the raw topic at a fixed pace, then send EOS and stop (Task 4).

    python -m kestrel_m2.streaming.producer              50 messages a second (STREAM_RATE in .env)
    python -m kestrel_m2.streaming.producer --rate 0     as fast as possible

One element of the JSON array = one message on kestrel.agent.events:
  key      the record's session_id, so one session stays in one partition, in order
  value    the record as JSON, without stated_goal: raw prompt or response text never goes on Kafka.
           An element that is broken JSON text in the file is sent as that text, unchanged
           (the consumer rejects it as UNPARSEABLE_RECORD)
  headers  source_file, source_line (its position in the array, from 1): the pointer back to the
           raw file that fact_rejected_record and stream_activity keep
The last element is the EOS control record. It is sent to EVERY partition, so the consumer knows
each partition is finished. Delivery: acks=all with an idempotent producer, so a retry inside the
producer never writes a message twice.
"""
import argparse
import json
import re
import time

from confluent_kafka import Producer

from kestrel_m2 import config

RAW_TEXT_FIELDS = ('stated_goal',)   # the agent's own words for its goal: free text, not metadata
SESSION_IN_TEXT = re.compile(r'"session_id"\s*:\s*"([^"]+)"')
GOAL_IN_TEXT = re.compile(r'"stated_goal"\s*:\s*("(?:[^"\\]|\\.)*"?|null)')


def to_message(element):
    """One element of the file -> (key, value) for Kafka, with the raw text removed."""
    if isinstance(element, dict):
        record = {k: v for k, v in element.items() if k not in RAW_TEXT_FIELDS}
        key = record.get('session_id') if isinstance(record.get('session_id'), str) else None
        return key, json.dumps(record)
    text = element if isinstance(element, str) else json.dumps(element)
    text = GOAL_IN_TEXT.sub('"stated_goal":null', text)       # broken JSON text: blank the goal too
    found = SESSION_IN_TEXT.search(text)
    return (found.group(1) if found else None), text


def is_eos(element):
    return isinstance(element, dict) and element.get('event_type') == 'EOS'


def replay(rate=config.STREAM_RATE, path=None, topic=config.RAW_TOPIC):
    """Send every element of the file; returns the number of messages sent."""
    path = path or config.DATA_DIR / config.STREAM_FILE
    elements = json.loads(path.read_text(encoding='utf-8'))
    producer = Producer({'bootstrap.servers': config.KAFKA_BOOTSTRAP, 'acks': 'all',
                         'enable.idempotence': True, 'linger.ms': 5})
    partitions = sorted(producer.list_topics(topic, timeout=20).topics[topic].partitions)
    failures = []

    def delivered(error, message):
        if error is not None:
            failures.append(error)

    sent, start = 0, time.monotonic()
    for line, element in enumerate(elements, start=1):
        if rate > 0:                                          # fixed pace: message n leaves at n / rate
            time.sleep(max(0.0, start + (line - 1) / rate - time.monotonic()))
        headers = {'source_file': config.STREAM_FILE, 'source_line': str(line)}
        if is_eos(element):
            for partition in partitions:
                producer.produce(topic, json.dumps(element), partition=partition, headers=headers,
                                 on_delivery=delivered)
                sent += 1
            break                                             # EOS: nothing after it is sent
        key, value = to_message(element)
        producer.produce(topic, value, key=key, headers=headers, on_delivery=delivered)
        producer.poll(0)                                      # serve delivery reports
        sent += 1
        if line % 1000 == 0:
            print(f'sent {line:,} of {len(elements):,}', flush=True)
    producer.flush()
    if failures:
        raise RuntimeError(f'{len(failures)} messages were not delivered, e.g. {failures[0]}')
    print(f'Producer done: {sent:,} messages to {topic} in {time.monotonic() - start:.0f} s '
          f'({len(elements) - 1:,} events + EOS on each of {len(partitions)} partitions).', flush=True)
    return sent


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--rate', type=float, default=config.STREAM_RATE, help='messages per second (0 = no pause)')
    replay(parser.parse_args().rate)


if __name__ == '__main__':
    main()
