"""Strict warehouse gates, COPY staging and natural-key upserts in one transaction."""
from pathlib import Path

import pandas as pd
from psycopg import sql
from psycopg.types.json import Jsonb

from kestrel_m2 import config
from kestrel_m2.catalog.source_catalog import source_catalogue
from kestrel_m2.contracts.door import rejection, json_value
from kestrel_m2.contracts.reasons import first_reason
from kestrel_m2.contracts.schemas import warehouse_schema
from kestrel_m2.contracts.zones import PipelineHalted, contract_failures, failure_reason
from .aggregates import build_aggregates
from .dims import reference_dimensions, calendar_dimensions
from .facts import build_facts, accepted_quality
from .frames import typed_frame


def apply_ddl(connection):
    connection.exec_driver_sql("SET LOCAL TIME ZONE 'UTC'")
    # Serialize batch loaders so two runs cannot allocate different keys for the same entity.
    connection.exec_driver_sql('SELECT pg_advisory_xact_lock(1262839378)')
    for path in sorted((Path(__file__).parent/'ddl').glob('*.sql')):
        connection.exec_driver_sql(path.read_text())


def assign_identity(connection, name, frame, identity):
    keys = list(config.WAREHOUSE_KEYS[name])
    existing = pd.read_sql_table(name, connection)
    incoming = frame.drop(columns=[identity], errors='ignore').merge(
        existing[keys+[identity]], on=keys, how='left', validate='one_to_one')
    missing = incoming[identity].isna()
    if missing.any():
        with connection.connection.driver_connection.cursor() as cursor:
            cursor.execute("SELECT nextval(pg_get_serial_sequence(%s, %s)) FROM generate_series(1, %s)",
                           (name, identity, int(missing.sum())))
            incoming.loc[missing, identity] = [row[0] for row in cursor.fetchall()]
    if name == 'dim_source_file':
        first_seen = existing.set_index(keys)
        index = pd.MultiIndex.from_frame(incoming[keys])
        for column in ('ingested_at','run_id'):
            prior = first_seen[column].reindex(index)
            incoming.loc[~missing, column] = prior.loc[prior.notna()].array
    return typed_frame(name, incoming)


def validate_table(name, frame, references):
    failures = contract_failures(warehouse_schema(name, references), frame)
    if failures.empty:
        return
    rejected = []
    for index, group in failures.loc[failures['index'].notna()].groupby('index'):
        if index not in frame.index:
            continue
        row = frame.loc[index]
        rejected.append(rejection(row.to_dict(), f'warehouse/{name}',
            int(row.get('source_line', index+1)), first_reason(group.apply(failure_reason, axis=1))))
    raise PipelineHalted(f'{name}: warehouse contract failed; entire load rolled back',
                         pd.DataFrame(rejected) if rejected else None, failures)


def copy_rows(cursor, target, frame):
    statement = sql.SQL('COPY {} ({}) FROM STDIN').format(
        sql.Identifier('pg_temp', target), sql.SQL(', ').join(map(sql.Identifier, frame.columns)))
    values = frame.astype(object).where(frame.notna(), None)
    for column in frame:
        if isinstance(frame[column].dtype, pd.DatetimeTZDtype):
            if frame[column].dt.nanosecond.fillna(0).ne(0).any():
                raise ValueError('PostgreSQL timestamp would lose nanoseconds')
            values[column] = pd.Series(frame[column].array.to_pydatetime(), index=frame.index, dtype=object)
            values[column] = values[column].where(frame[column].notna(), None)
    if 'raw_payload' in values:
        values['raw_payload'] = values.raw_payload.map(lambda value: Jsonb(json_value(value)))
    with cursor.copy(statement) as copy:
        for row in values.itertuples(index=False, name=None):
            copy.write_row(row)


def write_table(connection, name, frame, references, dates=None):
    keys = config.WAREHOUSE_KEYS[name]  # A fixed allowlist for SQL identifiers.
    validate_table(name, frame, references)
    stage = 'stage_' + name
    columns = sql.SQL(', ').join(map(sql.Identifier, frame.columns))
    with connection.connection.driver_connection.cursor() as cursor:
        cursor.execute(sql.SQL('CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP').format(
            sql.Identifier(stage), sql.Identifier(name)))
        copy_rows(cursor, stage, frame)
        if dates is not None:
            cursor.execute(sql.SQL('DELETE FROM {} WHERE date_key = ANY(%s)').format(sql.Identifier(name)),
                           (list(map(int, dates)),))
            action = sql.SQL('')
        else:
            frozen = set(keys)
            frozen |= {'dim_agent': {'agent_sk'}, 'dim_source_file': {'source_file_id'}}.get(name, set())
            if name == 'dim_source_file':
                frozen |= {'ingested_at','run_id'}
            updates = [column for column in frame.columns if column not in frozen]
            action = sql.SQL(' ON CONFLICT ({}) DO ').format(sql.SQL(', ').join(map(sql.Identifier, keys)))
            action += (sql.SQL('UPDATE SET ') + sql.SQL(', ').join(
                sql.SQL('{} = EXCLUDED.{}').format(sql.Identifier(column), sql.Identifier(column))
                for column in updates)) if updates else sql.SQL('NOTHING')
        cursor.execute(sql.SQL('INSERT INTO {} ({}) SELECT {} FROM {}{}').format(
            sql.Identifier(name), columns, columns, sql.Identifier('pg_temp', stage), action))
        cursor.execute(sql.SQL('SELECT count(*) FROM {} s JOIN {} t USING ({})').format(
            sql.Identifier('pg_temp', stage), sql.Identifier(name), sql.SQL(', ').join(map(sql.Identifier, keys))))
        if cursor.fetchone()[0] != len(frame):
            raise ValueError(f'{name}: staging join multiplied or lost rows')
        cursor.execute(sql.SQL('DROP TABLE {}').format(sql.Identifier('pg_temp', stage)))
    print(f'Warehouse: {name}: {len(frame):,}', flush=True)


def snapshots(connection):
    result = {}
    with connection.connection.driver_connection.cursor() as cursor:
        for name, keys in config.WAREHOUSE_KEYS.items():
            cursor.execute(sql.SQL("SELECT count(*), md5(coalesce(string_agg(t::text, '' ORDER BY {}), '')) FROM {} t").format(
                sql.SQL(', ').join(map(sql.Identifier, keys)), sql.Identifier(name)))
            count, checksum = cursor.fetchone()
            result[name] = dict(count=count, checksum=checksum)
    return result


def _load_warehouse(connection, silver, canonical):
    """Caller owns the transaction; any failure must escape it to roll back all tables."""
    apply_ddl(connection)
    catalogue = assign_identity(connection, 'dim_source_file',
        source_catalogue(config.DATA_DIR, config.OUTPUT_DIR), 'source_file_id')
    references = {'dim_source_file': catalogue}
    write_table(connection, 'dim_source_file', catalogue, references)
    dimensions = reference_dimensions(silver)
    dimensions['dim_agent'] = assign_identity(connection, 'dim_agent', dimensions['dim_agent'], 'agent_sk')
    days, minutes = calendar_dimensions(canonical.event_time_utc)
    dimensions.update(dim_date=days, dim_time=minutes)
    dimensions = {name: typed_frame(name, frame) for name, frame in dimensions.items()}
    references.update(dimensions)
    facts = build_facts(silver, canonical, references)
    # A usable rejected timestamp still needs a date FK outside the accepted range.
    days, _ = calendar_dimensions(pd.concat([canonical.event_time_utc,
                                             facts['fact_rejected_record'].event_time_utc]))
    dimensions['dim_date'] = typed_frame('dim_date', days)
    references['dim_date'] = dimensions['dim_date']
    for name in ('dim_tenant','dim_tool','dim_policy','dim_date','dim_time','dim_agent',
                 'bridge_policy_tool','bridge_policy_egress','bridge_policy_denied_port'):
        frame = typed_frame(name, dimensions[name])
        write_table(connection, name, frame, references)
        references[name] = frame
    for name in ('fact_session','fact_prompt_turn','fact_tool_call','fact_network_flow',
                 'fact_sandbox_decision','fact_siem_alert','fact_rejected_record'):
        write_table(connection, name, facts[name], references)
        references[name] = facts[name]
    quality = accepted_quality(silver, catalogue)
    if (quality.isna().any().any() or not quality.date_key.isin(references['dim_date'].date_key).all()
            or not quality.source_file_id.isin(catalogue.source_file_id).all()):
        raise ValueError('Accepted-source quality stage has missing fields or unresolved lineage')
    with connection.connection.driver_connection.cursor() as cursor:
        cursor.execute('CREATE TEMP TABLE accepted_quality (date_key integer NOT NULL, '
                       'source_file_id bigint NOT NULL, event_type text NOT NULL, '
                       'is_late boolean NOT NULL) ON COMMIT DROP')
        copy_rows(cursor, 'accepted_quality', quality)
    for name, frame in build_aggregates(connection).items():
        write_table(connection, name, frame, references, dates=references['dim_date'].date_key)
    connection.exec_driver_sql('DROP TABLE pg_temp.accepted_quality')
    actual = pd.read_sql_query('SELECT source_file_id, sum(received_count) AS received, '
        'sum(rejected_count) AS rejected FROM data_quality_metrics GROUP BY 1', connection).set_index('source_file_id')
    expected = catalogue.loc[catalogue.path.isin('raw/' + silver['reconciliation'].index)]
    if not actual.received.reindex(expected.source_file_id).to_numpy().tolist() == expected.row_count.to_list():
        raise ValueError('Warehouse quality totals do not reconcile to original file record counts')
    report = dict(status='passed', tables=snapshots(connection), canonical_rows=len(canonical),
                  rejected_rows=len(silver['rejects']))
    return report, catalogue


def load_warehouse(connection, silver, canonical):
    try:
        return _load_warehouse(connection, silver, canonical)
    except (ValueError, TypeError) as error:
        raise PipelineHalted(f'Warehouse transformation failed; entire load rolled back: {error}') from error


def publish_report(report, catalogue):
    """Only publish warehouse success after the database transaction commits."""
    import json
    config.CATALOG_DIR.mkdir(parents=True, exist_ok=True)
    catalogue.to_parquet(config.CATALOG_DIR/'source_catalog.parquet', index=False)
    (config.OUTPUT_DIR/'warehouse_report.json').write_text(json.dumps(report, indent=2)+'\n')
