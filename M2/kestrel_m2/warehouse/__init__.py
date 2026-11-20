"""The PostgreSQL star schema (run_batch step 7).

schema.sql      every table, key and index, created if missing
dimensions.py   one function per dimension table, from the silver tables
facts.py        one function per fact table, from the canonical activity and silver tables
aggregates.py   the four aggregate tables (three in SQL, data quality in pandas)
checks.py       Pandera check of each frame against its table's columns, read from PostgreSQL
load.py         the load: one transaction, natural-key upserts, row counts and checksums
"""
