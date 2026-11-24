"""Step 7 of the batch pipeline: load the star schema into PostgreSQL, idempotently.

    load_warehouse(connection, silver, canonical)   called by run_batch inside ONE transaction

Order: schema.sql -> source files -> dimensions -> facts -> aggregates -> reconcile.
Every table is written the same way (write_table):
  1. check the frame with Pandera (checks.py)
  2. COPY it into a temporary staging table
  3. INSERT ... ON CONFLICT (natural key) DO UPDATE   -> running the load twice changes nothing
     (aggregates: delete the load's dates, then insert; dim_source_file: DO NOTHING, so the
     first time a file was seen is kept)
If anything fails, the caller's transaction rolls back and no table changes.
"""
import json
import math
from pathlib import Path

import pandas as pd
from psycopg import sql
from psycopg.types.json import Jsonb

from kestrel_m2 import config
from kestrel_m2.beyond_tables.catalog import source_catalogue
from kestrel_m2.beyond_tables.policies import flatten_policies
from kestrel_m2.contracts.quarantine import PipelineHalted
from . import dimensions as dims
from .aggregates import SQL as AGGREGATE_SQL, data_quality_metrics
from .checks import check_frame
from .facts import build_facts

SCHEMA = Path(__file__).with_name('schema.sql')
FACT_ORDER = ['fact_session', 'fact_prompt_turn', 'fact_tool_call', 'fact_network_flow',
              'fact_sandbox_decision', 'fact_siem_alert', 'fact_rejected_record']


def load_warehouse(connection, silver, canonical):
    """Load everything; returns (report, catalogue). Raises PipelineHalted on any failure."""
    try:
        cursor = connection.connection.driver_connection.cursor()

        # 1. Tables (created only if missing), UTC, and one loader at a time.
        cursor.execute("SET LOCAL TIME ZONE 'UTC'")
        cursor.execute('SELECT pg_advisory_xact_lock(1262839378)')
        cursor.execute(SCHEMA.read_text())

        # 2. Source files: what this load is built from (the catalogue, Task 3).
        catalogue = source_catalogue(config.DATA_DIR)
        write_table(cursor, 'dim_source_file', catalogue, on_conflict='nothing')
        catalogue = pd.read_sql_query('SELECT * FROM dim_source_file', connection).merge(
            catalogue[['path', 'sha256']], on=['path', 'sha256'])        # with ids and first-seen times
        source_ids = dict(zip(catalogue.path, catalogue.source_file_id))

        # 3. Dimensions (dim_date comes later: its range includes the rejected records' dates).
        write_table(cursor, 'dim_tenant', dims.dim_tenant(silver))
        write_table(cursor, 'dim_tool', dims.dim_tool(silver))
        policies = flatten_policies(config.DATA_DIR)                   # DuckDB (Task 3)
        write_table(cursor, 'dim_policy', dims.dim_policy(policies, silver))
        for name, frame in dims.policy_lists(policies, silver).items():
            write_table(cursor, name, frame)
        write_table(cursor, 'dim_time', dims.dim_time())
        write_table(cursor, 'dim_agent', dims.dim_agent(silver))
        agents = pd.read_sql_query(
            'SELECT agent_id, release_version, agent_sk, sandbox_profile_id FROM dim_agent', connection)

        # 4. Facts.
        facts = build_facts(silver, canonical, agents, source_ids)
        dates = dims.dim_date(pd.concat([canonical.event_time_utc, facts['fact_rejected_record'].event_time_utc]))
        write_table(cursor, 'dim_date', dates)
        for name in FACT_ORDER:
            write_table(cursor, name, facts[name])

        # 5. Aggregates, for every date of this load.
        date_keys = [int(key) for key in dates.date_key]
        for name, query in AGGREGATE_SQL.items():
            cursor.execute(sql.SQL('DELETE FROM {} WHERE date_key = ANY(%s)').format(sql.Identifier(name)), (date_keys,))
            cursor.execute(sql.SQL('INSERT INTO {} ').format(sql.Identifier(name)) + sql.SQL(query))
        quality = data_quality_metrics(silver, facts['fact_rejected_record'], source_ids)
        write_table(cursor, 'data_quality_metrics', quality, replace_dates=date_keys)

        # 6. Nothing lost: per raw file, received in the warehouse = rows in the file.
        received = quality.groupby('source_file_id').received_count.sum()
        files = catalogue.loc[catalogue.path.isin(silver['reconciliation'].index)]
        if not received.reindex(files.source_file_id).tolist() == files.row_count.tolist():
            raise ValueError('received records in the warehouse do not match the raw files')

        report = dict(status='passed', canonical_rows=len(canonical), rejected_rows=len(silver['rejects']),
                      tables=snapshots(cursor))
        return report, catalogue
    except (ValueError, TypeError, KeyError) as error:
        raise PipelineHalted(f'warehouse load failed, nothing written: {error}') from error


def write_table(cursor, table, frame, on_conflict='update', replace_dates=None, keys=None):
    """Check one frame, then upsert it on the table's natural key (see the module docstring).
    keys: the natural key, for a table outside config.WAREHOUSE_KEYS (the analytics_* tables)."""
    frame = check_frame(cursor, table, frame)
    columns = sql.SQL(', ').join(map(sql.Identifier, frame.columns))
    cursor.execute(sql.SQL('CREATE TEMP TABLE stage ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA')
                   .format(columns, sql.Identifier(table)))
    copy_rows(cursor, 'stage', frame)

    keys = keys or config.WAREHOUSE_KEYS[table]
    others = [c for c in frame.columns if c not in keys]
    if replace_dates is not None:
        cursor.execute(sql.SQL('DELETE FROM {} WHERE date_key = ANY(%s)').format(sql.Identifier(table)), (replace_dates,))
        conflict = sql.SQL('')
    elif on_conflict == 'nothing' or not others:
        conflict = sql.SQL(' ON CONFLICT ({}) DO NOTHING').format(sql.SQL(', ').join(map(sql.Identifier, keys)))
    else:
        conflict = sql.SQL(' ON CONFLICT ({}) DO UPDATE SET {}').format(
            sql.SQL(', ').join(map(sql.Identifier, keys)),
            sql.SQL(', ').join(sql.SQL('{0} = EXCLUDED.{0}').format(sql.Identifier(c)) for c in others))
    cursor.execute(sql.SQL('INSERT INTO {} ({}) SELECT {} FROM stage').format(sql.Identifier(table), columns, columns)
                   + conflict)
    cursor.execute('DROP TABLE stage')


def copy_rows(cursor, table, frame):
    """COPY a frame into a table: nulls as NULL, timestamps as Python datetimes, payloads as JSONB."""
    values = frame.astype(object).where(frame.notna(), None)
    for column in frame:
        if isinstance(frame[column].dtype, pd.DatetimeTZDtype):
            if frame[column].dt.nanosecond.fillna(0).ne(0).any():
                raise ValueError(f'{column}: PostgreSQL timestamps would lose nanoseconds')
            values[column] = pd.Series(frame[column].array.to_pydatetime(), index=frame.index, dtype=object
                                       ).where(frame[column].notna(), None)
    if 'raw_payload' in values:
        values['raw_payload'] = values.raw_payload.map(lambda value: Jsonb(json_value(value)))
    statement = sql.SQL('COPY {} ({}) FROM STDIN').format(
        sql.Identifier(table), sql.SQL(', ').join(map(sql.Identifier, frame.columns)))
    with cursor.copy(statement) as copy:
        for row in values.itertuples(index=False, name=None):
            copy.write_row(row)


def json_value(value):
    """A pandas/numpy value as plain JSON (for raw_payload)."""
    if value is None or value is pd.NA or value is pd.NaT or (isinstance(value, float) and not math.isfinite(value)):
        return None
    if isinstance(value, dict):
        return {str(k): json_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_value(v) for v in value]
    if hasattr(value, 'isoformat'):
        return value.isoformat()
    if hasattr(value, 'tolist'):
        return json_value(value.tolist())
    return value


def snapshots(cursor):
    """Row count and an ordered checksum of every table: what the run-twice test compares."""
    result = {}
    for name, keys in config.WAREHOUSE_KEYS.items():
        cursor.execute(sql.SQL("SELECT count(*), md5(coalesce(string_agg(t::text, '' ORDER BY {}), '')) FROM {} t")
                       .format(sql.SQL(', ').join(map(sql.Identifier, keys)), sql.Identifier(name)))
        count, checksum = cursor.fetchone()
        result[name] = dict(count=count, checksum=checksum)
    return result


def publish_report(report, catalogue):
    """Written only after the transaction committed."""
    config.CATALOG_DIR.mkdir(parents=True, exist_ok=True)
    catalogue.to_parquet(config.CATALOG_DIR / 'source_catalog.parquet', index=False)
    (config.OUTPUT_DIR / 'warehouse_report.json').write_text(json.dumps(report, indent=2) + '\n')
