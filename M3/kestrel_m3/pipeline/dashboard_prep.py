"""The dashboard_prep task: refresh what the dashboard reads, then record "data as of".

    python -m kestrel_m3.pipeline.steps dashboard_prep run_id=manual

1  the dash_* materialized views (sql/dashboard.sql) are created if missing, then refreshed
2  ANALYZE, so PostgreSQL plans the dashboard's queries on fresh statistics
3  the table and column comments the MCP server returns (mcp/comments.sql): every table exists by now
4  ops.pipeline_run gets this run's data_as_of: the moment the data the dashboard shows was ready
"""
from pathlib import Path

from sqlalchemy import text

from .. import config
from .steps import engine, ensure_ops

VIEWS = ('dash_session', 'dash_violation', 'dash_quality_daily', 'dash_reject', 'dash_stream')
COMMENTS_SQL = Path(__file__).resolve().parents[1] / 'mcp' / 'comments.sql'


def run(run_id='manual'):
    db = engine()
    try:
        with db.begin() as connection:
            ensure_ops(connection)
            connection.exec_driver_sql((config.SQL_DIR / 'dashboard.sql').read_text())
            for view in VIEWS:
                connection.exec_driver_sql(f'REFRESH MATERIALIZED VIEW {view}')
                connection.exec_driver_sql(f'ANALYZE {view}')
                rows = connection.execute(text(f'SELECT count(*) FROM {view}')).scalar()
                print(f'dashboard_prep: {view} refreshed, {rows:,} rows', flush=True)
            connection.exec_driver_sql(COMMENTS_SQL.read_text(encoding='utf-8'))
            print('dashboard_prep: table and column comments applied (for the MCP server)', flush=True)
            data_as_of = connection.execute(text("""
                INSERT INTO ops.pipeline_run (run_id, data_as_of, status) VALUES (:run_id, clock_timestamp(), 'prepared')
                ON CONFLICT (run_id) DO UPDATE SET data_as_of = EXCLUDED.data_as_of, status = 'prepared'
                RETURNING data_as_of"""), {'run_id': run_id}).scalar()
    finally:
        db.dispose()
    print(f'dashboard_prep: data as of {data_as_of:%Y-%m-%d %H:%M:%S %Z} (run {run_id})', flush=True)
