"""Kestrel M2 streaming (Task 4): the live feed through Kafka.

producer.py   replay stream_events.json into the raw topic at a fixed pace, then EOS
curate.py     one message in, a decision out: accepted (curated) or rejected with one reason
consumer.py   read the raw topic, decide, write the curated/rejected topics and tables, then commit
windows.py    bonus: one-minute windows per tenant over the curated topic, in Spark
"""
