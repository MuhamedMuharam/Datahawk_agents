"""The run-twice test (Task 2): load the full pack twice; no table may change.

Needs PostgreSQL (docker compose up -d postgres). Run from the repository root:
    PYTHONPATH=M1:M2 python M2/tests/test_idempotency.py
Everything happens in a throwaway schema inside one transaction that is rolled back at the end,
so the real warehouse is never touched. Takes about 5 minutes.

It checks:
  1. run twice: every one of the 21 tables has the same row count and checksum after the
     second load (the checksum covers every column, ids and arrays included)
  2. the warehouse agrees with pandas: fact counts, token/cost sums, durations, aggregates
  3. a broken row halts the load and leaves every table as it was
"""
import math
from uuid import uuid4

import pandas as pd
from psycopg import sql
from sqlalchemy import create_engine

from kestrel_m2 import config
from kestrel_m2.contracts.quarantine import PipelineHalted
from kestrel_m2.run_batch import run_contracts
from kestrel_m2.warehouse.load import load_warehouse, snapshots, write_table


def check_against_pandas(connection, silver, canonical):
    """Recompute what each table must contain from the silver tables and compare."""
    def value(query):
        return connection.exec_driver_sql(query).scalar_one()
    activity = silver['activity']
    expected = {
        'fact_session': activity.loc[activity.event_type.eq('session.start'), 'session_id'].nunique(),
        'fact_prompt_turn': int(activity.event_type.eq('llm.turn').sum()),
        'fact_tool_call': int(activity.event_type.eq('tool.call').sum()),
        'fact_network_flow': len(silver['network_flows']),
        'fact_sandbox_decision': len(silver['sandbox_audit']),
        'fact_siem_alert': len(silver['siem_alerts']),
        'fact_rejected_record': len(silver['rejects']),
    }
    for table, count in expected.items():
        assert value(f'SELECT count(*) FROM {table}') == count, table
    assert value('SELECT sum(event_count) FROM fact_session') == len(activity)
    assert value('SELECT sum(tool_attempts) FROM fact_session') == expected['fact_tool_call']

    turns = canonical.loc[canonical.activity_type.eq('prompt_turn')]
    for column in ('tokens_in', 'tokens_out', 'cost_usd'):
        assert math.isclose(float(value(f'SELECT sum({column}) FROM fact_prompt_turn')),
                            float(turns[column].sum()), abs_tol=1e-6), column
        assert value(f'SELECT count(*) FROM fact_prompt_turn WHERE {column} IS NULL') == int(turns[column].isna().sum())

    first_end = activity.loc[activity.event_type.isin(['session.end', 'session.error'])].groupby('session_id').event_time_utc.min()
    start = activity.loc[activity.event_type.eq('session.start')].groupby('session_id').event_time_utc.min()
    durations = (first_end - start).dt.total_seconds()
    assert math.isclose(float(value('SELECT sum(duration_s) FROM fact_session')), float(durations.sum()), abs_tol=1e-6)

    assert value("SELECT count(*) FROM dim_tenant WHERE tenant_id = 'tn_004'") == 0
    assert value('SELECT sum(session_count) FROM agent_daily_behaviour') == expected['fact_session']
    assert value('SELECT sum(tool_call_count) FROM agent_daily_behaviour') == expected['fact_tool_call']
    violating = canonical.loc[canonical.activity_type.isin(['tool_call', 'network_flow'])
                              & canonical.is_policy_violation.fillna(False), 'session_id'].nunique()
    assert value('SELECT sum(violating_session_count) FROM tenant_risk_metrics') == violating
    assert value('SELECT sum(received_count) FROM data_quality_metrics') == int(silver['reconciliation'].received.sum())
    assert value('SELECT sum(rejected_count) FROM data_quality_metrics') == len(silver['rejects'])
    assert value('SELECT sum(late_count) FROM data_quality_metrics') == int(activity.is_late.sum())

    # Every fact's policy version was really in force at the fact's time.
    for table in expected:
        if table != 'fact_rejected_record':
            assert value(f'''SELECT count(*) FROM {table} f JOIN dim_policy p
                ON p.sandbox_profile_id = f.sandbox_profile_id AND p.policy_version = f.policy_version_applied
                WHERE f.event_time_utc < p.effective_from OR f.event_time_utc >= p.effective_to''') == 0, table
    reasons = pd.read_sql_query('SELECT reason::text, count(*) AS n FROM fact_rejected_record GROUP BY 1', connection)
    assert reasons.set_index('reason').n.to_dict() == silver['rejects'].reason.value_counts().to_dict()
    return expected


def run_twice():
    silver, canonical = run_contracts()
    engine = create_engine(config.DATABASE_URL)
    try:
        with engine.connect() as connection:
            transaction = connection.begin()
            try:
                cursor = connection.connection.driver_connection.cursor()
                schema = 'run_twice_' + uuid4().hex[:8]
                cursor.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
                cursor.execute(sql.SQL('SET LOCAL search_path TO {}').format(sql.Identifier(schema)))

                # 1. Run twice.
                first, _ = load_warehouse(connection, silver, canonical)
                second, _ = load_warehouse(connection, silver, canonical)
                changed = [t for t in first['tables'] if first['tables'][t] != second['tables'][t]]
                assert not changed, f'the second load changed {changed}'
                print('1. run twice: all 21 tables have the same row count and checksum')

                # 2. Agrees with pandas.
                check_against_pandas(connection, silver, canonical)
                print('2. the warehouse agrees with the silver tables and the canonical activity')

                # 3. A broken row halts and changes nothing.
                tenants = pd.read_sql_table('dim_tenant', connection)
                with connection.begin_nested() as savepoint:
                    write_table(cursor, 'dim_tenant', tenants.assign(tenant_name='changed'))   # valid ...
                    try:
                        write_table(cursor, 'dim_tenant', tenants.assign(tenant_id=None))       # ... then broken
                        raise AssertionError('a tenant without an id was loaded')
                    except PipelineHalted:
                        savepoint.rollback()
                assert snapshots(cursor) == second['tables'], 'the failed write changed a table'
                print('3. a broken row halts the load and every table stays as it was')
                print('PASS', flush=True)
            finally:
                transaction.rollback()          # drops the throwaway schema and everything in it
    finally:
        engine.dispose()


if __name__ == '__main__':
    run_twice()
