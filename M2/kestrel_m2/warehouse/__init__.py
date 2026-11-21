"""Task 2: the warehouse (PostgreSQL, run_batch step 7) and the storage (Parquet files, step 6).

schema.sql      every table, key and index, created if missing
dimensions.py   one function per dimension table, from the silver tables
facts.py        one function per fact table, from the canonical activity and silver tables
aggregates.py   the four aggregate tables (three in SQL, data quality in pandas)
checks.py       Pandera check of each frame against its table's columns, read from PostgreSQL
load.py         the load: one transaction, natural-key upserts, row counts and checksums
storage.py      not PostgreSQL: the curated activity as Parquet files, read by DuckDB and Spark
"""
