"""Full PostgreSQL check: run this file explicitly; ordinary unit discovery needs no DB."""
import math
from uuid import uuid4

import pandas as pd
from psycopg import sql
from sqlalchemy import create_engine

from kestrel_m2 import config
from kestrel_m2.contracts.zones import PipelineHalted
from kestrel_m2.run_batch import run_contracts
from kestrel_m2.warehouse.frames import typed_frame
from kestrel_m2.warehouse.load import load_warehouse, snapshots, write_table


def assert_reconciliation(connection, silver, canonical):
    def scalar(query):
        return connection.exec_driver_sql(query).scalar_one()
    activity = silver['activity']
    expected = {
        'fact_session': activity.loc[activity.event_type.eq('session.start'),'session_id'].nunique(),
        'fact_prompt_turn': int(activity.event_type.eq('llm.turn').sum()),
        'fact_tool_call': int(activity.event_type.eq('tool.call').sum()),
        'fact_network_flow': len(silver['network_flows']),
        'fact_sandbox_decision': len(silver['sandbox_audit']),
        'fact_siem_alert': len(silver['siem_alerts']),
        'fact_rejected_record': len(silver['rejects']),
    }
    for table, count in expected.items():
        assert scalar(f'SELECT count(*) FROM {table}') == count, table
    assert scalar('SELECT sum(event_count) FROM fact_session') == len(activity)
    assert scalar('SELECT sum(tool_attempts) FROM fact_session') == expected['fact_tool_call']
    turns = canonical.loc[canonical.activity_type.eq('prompt_turn')]
    for column in ('tokens_in','tokens_out','cost_usd'):
        actual = scalar(f'SELECT sum({column}) FROM fact_prompt_turn')
        assert math.isclose(float(actual), float(turns[column].sum()), abs_tol=1e-6), column
        assert scalar(f'SELECT count(*) FROM fact_prompt_turn WHERE {column} IS NULL') == int(turns[column].isna().sum())
    end_times = activity.loc[activity.event_type.isin(['session.end','session.error'])].groupby('session_id').event_time_utc.min()
    start_times = activity.loc[activity.event_type.eq('session.start')].groupby('session_id').event_time_utc.min()
    durations = (end_times-start_times).dt.total_seconds()
    assert math.isclose(float(scalar('SELECT sum(duration_s) FROM fact_session')), float(durations.sum()), abs_tol=1e-6)
    assert scalar('SELECT count(*) FROM fact_session WHERE duration_s IS NULL') == int(durations.isna().sum())
    assert scalar('SELECT count(*) FROM dim_time') == 1440
    assert scalar("SELECT count(*) FROM dim_tenant WHERE tenant_id = 'tn_004'") == 0
    assert scalar('SELECT sum(session_count) FROM agent_daily_behaviour') == expected['fact_session']
    assert scalar('SELECT sum(tool_call_count) FROM agent_daily_behaviour') == expected['fact_tool_call']
    assert scalar('SELECT sum(network_flow_count) FROM agent_daily_behaviour') == expected['fact_network_flow']
    violating = canonical.loc[canonical.activity_type.isin(['tool_call','network_flow'])
                              & canonical.is_policy_violation.fillna(False), 'session_id'].nunique()
    assert scalar('SELECT sum(violating_session_count) FROM tenant_risk_metrics') == violating
    assert scalar('SELECT sum(received_count) FROM data_quality_metrics') == int(silver['reconciliation'].received.sum())
    assert scalar('SELECT sum(rejected_count) FROM data_quality_metrics') == len(silver['rejects'])
    assert scalar('SELECT sum(late_count) FROM data_quality_metrics') == int(activity.is_late.sum())
    assert scalar("SELECT count(*) FROM fact_siem_alert WHERE match_status IN ('unmatched','non_kestrel_source') AND (flow_id IS NOT NULL OR session_id IS NOT NULL)") == 0
    for table in expected:
        if table == 'fact_rejected_record':
            continue
        assert scalar(f'''SELECT count(*) FROM {table} f JOIN dim_policy p
            ON p.sandbox_profile_id = f.sandbox_profile_id AND p.policy_version = f.policy_version_applied
            WHERE f.event_time_utc < p.valid_from OR f.event_time_utc >= p.valid_to''') == 0, table
    actual_reasons = pd.read_sql_query('SELECT reason::text AS reason, count(*) AS n FROM fact_rejected_record GROUP BY 1', connection)
    assert actual_reasons.set_index('reason').n.to_dict() == silver['rejects'].reason.value_counts().to_dict()
    return expected


def run_idempotency():
    silver, canonical = run_contracts()
    schema = 'm2_test_' + uuid4().hex
    engine = create_engine(config.DATABASE_URL)
    try:
        with engine.connect() as connection:
            transaction = connection.begin()
            try:
                with connection.connection.driver_connection.cursor() as cursor:
                    cursor.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
                    cursor.execute(sql.SQL('SET LOCAL search_path TO {}').format(sql.Identifier(schema)))
                first, first_catalogue = load_warehouse(connection, silver, canonical)
                counts = assert_reconciliation(connection, silver, canonical)
                # The replay repeats transformations, identity resolution, COPY, upserts and aggregates.
                second, second_catalogue = load_warehouse(connection, silver, canonical)
                assert first['tables'] == second['tables'], 'Run-twice counts/checksums changed'
                assert_reconciliation(connection, silver, canonical)
                pd.testing.assert_frame_equal(first_catalogue, second_catalogue)
                # Seed a sequence gap: agent keys must remain natural-key mappings, never row positions.
                before = pd.read_sql_query('SELECT agent_id, release_version, agent_sk FROM dim_agent ORDER BY 1,2', connection)
                connection.exec_driver_sql("SELECT nextval(pg_get_serial_sequence('dim_agent','agent_sk'))")
                from kestrel_m2.warehouse.load import assign_identity
                from kestrel_m2.warehouse.dims import reference_dimensions
                shuffled = reference_dimensions(silver)['dim_agent'].sample(frac=1, random_state=7)
                remapped = assign_identity(connection, 'dim_agent', shuffled, 'agent_sk').sort_values(['agent_id','release_version'])
                pd.testing.assert_frame_equal(before, remapped[before.columns].reset_index(drop=True), check_dtype=False)
                # A failure after a valid write must roll back both changes, preserving the loaded warehouse.
                tenants = typed_frame('dim_tenant', pd.read_sql_table('dim_tenant', connection))
                with connection.begin_nested() as savepoint:
                    changed = tenants.copy()
                    changed.loc[0,'tenant_name'] = 'rollback probe'
                    write_table(connection, 'dim_tenant', changed, {})
                    broken = tenants.copy()
                    broken.loc[0,'tenant_id'] = None
                    try:
                        write_table(connection, 'dim_tenant', broken, {})
                    except PipelineHalted as error:
                        assert not error.failures.empty and not error.rejects.empty
                        savepoint.rollback()
                    else:
                        raise AssertionError('Invalid warehouse row was admitted')
                assert snapshots(connection) == second['tables'], 'Rollback changed warehouse content'
                print('PASS: 21 tables have identical counts and checksums; reconciliation, stable keys and rollback passed.', flush=True)
                return pd.DataFrame(second['tables']).T, counts
            finally:
                transaction.rollback()  # Removes only this disposable schema and all its test rows.
    finally:
        engine.dispose()


if __name__ == '__main__':
    run_idempotency()
