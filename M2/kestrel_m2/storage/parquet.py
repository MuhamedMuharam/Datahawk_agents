"""Task 2, storage: the curated activity as partitioned Parquet, the CSV benchmark, DuckDB queries.

    write_partitioned()   run_batch step 6. One folder per UTC day, one file in each:
                          output/parquet/activity/event_date=2026-03-15/data_0.parquet
    benchmark()           the same rows in five layouts: size, file count, time of two questions
    row_groups()          each row group's first and last event_date, read from the file's footer
    files_scanned()       how many of a folder's files DuckDB opened for a query (partition pruning)
    read_activity()       how DuckDB reads any of the layouts, for use in FROM

Everything here is DuckDB SQL straight on files: no server, no loading step.
DuckDB is set to UTC, so event_date is the UTC day of event_time_utc, as in the warehouse.
"""
import re
import shutil
import time
from pathlib import Path

import duckdb
import pandas as pd

from kestrel_m2 import config

BENCHMARK_DIR = config.OUTPUT_DIR / 'benchmark'
DAY = '2026-03-15'

# Question 1, one day: tool calls and violations per tenant on 15 March.
ONE_DAY = f"""
    SELECT tenant_id, count(*) AS tool_calls, count(*) FILTER (WHERE is_policy_violation) AS violations
    FROM {{table}}
    WHERE event_date = DATE '{DAY}' AND activity_type = 'tool_call'
    GROUP BY tenant_id ORDER BY tenant_id"""

# Question 2, every row: events per activity type.
WHOLE_TABLE = "SELECT activity_type, count(*) AS events FROM {table} GROUP BY 1 ORDER BY 1"


def connect():
    con = duckdb.connect()
    con.sql("SET TimeZone = 'UTC'")
    return con


def curated_rows(source, sort=True):
    """SELECT for the curated activity: the canonical columns plus event_date (the UTC day)."""
    order = " ORDER BY event_time_utc, activity_id" if sort else ""
    return (f"SELECT *, CAST(event_time_utc AS DATE) AS event_date "
            f"FROM read_parquet('{Path(source).as_posix()}'){order}")


def read_activity(path):
    """FROM clause for a CSV file, a Parquet file, or a partitioned folder."""
    path = Path(path)
    if path.suffix == '.csv':
        return f"read_csv('{path.as_posix()}')"
    if path.suffix == '.parquet':
        return f"read_parquet('{path.as_posix()}')"
    return f"read_parquet('{path.as_posix()}/**/*.parquet', hive_partitioning = true)"


def write_partitioned(source=None, target=None):
    """Write the curated activity partitioned by event_date, replacing the last run. Returns the file count."""
    source = Path(source or config.CANONICAL_PATH)
    target = Path(target or config.PARQUET_ACTIVITY_DIR)
    shutil.rmtree(target, ignore_errors=True)
    target.parent.mkdir(parents=True, exist_ok=True)
    connect().execute(f"COPY ({curated_rows(source)}) TO '{target.as_posix()}' "
                      f"(FORMAT parquet, COMPRESSION zstd, PARTITION_BY (event_date))")
    return len(list(target.rglob('*.parquet')))


def best_of(con, query, repeat=3):
    """The fastest of a few runs, in seconds, so one slow run doesn't mislead."""
    times = []
    for _ in range(repeat):
        start = time.perf_counter()
        con.sql(query).fetchall()
        times.append(time.perf_counter() - start)
    return min(times)


def benchmark(source=None, folder=None):
    """Write the same rows five ways, then measure size, file count and the two questions."""
    source, folder = Path(source or config.CANONICAL_PATH), Path(folder or BENCHMARK_DIR)
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    unsorted, by_time = curated_rows(source, sort=False), curated_rows(source)
    with_hour = f"SELECT *, hour(event_time_utc) AS event_hour FROM ({by_time})"
    layouts = {   # layout -> (path, rows to write, DuckDB COPY options)
        'CSV': ('activity.csv', unsorted, "HEADER"),
        'Parquet, one file': ('activity.parquet', unsorted, "FORMAT parquet, COMPRESSION zstd"),
        'Parquet, sorted by time, 100k-row groups': ('activity_sorted.parquet', by_time,
                                                     "FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000"),
        'Parquet, partitioned by event_date': ('by_event_date', by_time,
                                               "FORMAT parquet, COMPRESSION zstd, PARTITION_BY (event_date)"),
        'Parquet, partitioned by event_date and hour': ('by_hour', with_hour,
                                                        "FORMAT parquet, COMPRESSION zstd, PARTITION_BY (event_date, event_hour)"),
    }
    con, results = connect(), []
    for layout, (name, rows, options) in layouts.items():
        path = folder / name
        con.execute(f"COPY ({rows}) TO '{path.as_posix()}' ({options})")
        files = [path] if path.is_file() else list(path.rglob('*.parquet'))
        table = read_activity(path)
        results.append({
            'layout': layout,
            'size_mb': round(sum(f.stat().st_size for f in files) / 1e6, 1),
            'files': len(files),
            'one_day_s': round(best_of(con, ONE_DAY.format(table=table)), 4),
            'whole_table_s': round(best_of(con, WHOLE_TABLE.format(table=table)), 4),
        })
    return pd.DataFrame(results).set_index('layout')


def row_groups(path):
    """Each row group's row count and first and last event_date, from the Parquet footer only."""
    con = connect()
    return con.sql(f"""
        SELECT row_group_id, row_group_num_rows AS rows, stats_min AS first_day, stats_max AS last_day
        FROM parquet_metadata('{Path(path).as_posix()}')
        WHERE path_in_schema = 'event_date' ORDER BY row_group_id""").df()


def files_scanned(query):
    """(files opened, files in the folder) for a query on a partitioned folder, from EXPLAIN ANALYZE."""
    con = connect()
    plan = con.sql('EXPLAIN ANALYZE ' + query).fetchall()[0][1]
    pruned = re.search(r'Scanning Files: (\d+)/(\d+)', plan)     # only shown when files were skipped
    if pruned:
        return int(pruned[1]), int(pruned[2])
    read = int(re.search(r'Total Files Read: (\d+)', plan)[1])
    return read, read
