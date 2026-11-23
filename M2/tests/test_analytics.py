"""Task 5: two analyses validated against an independent calculation, the bonus, and the label rule.

Needs PostgreSQL with the warehouse loaded and the analytics written (python -m kestrel_m2.analytics.run);
the bonus test also needs the Spark server. Each test is skipped, with the reason, when its service is not up.
Run from M2/:  python -m unittest tests.test_analytics -v

  A7  recomputed in DuckDB, here in the test, from the warehouse rows (pandas reads them), not by Spark
  A9  checked on a sample: its 20 sessions, recounted in pandas, plus 500 other terminal sessions,
      none of which may have more attempts than A9's last row
  A4  bonus: the window version equals the self-join version (in Spark)
  A10 the detection rules never read the labels
"""
import unittest

import duckdb
import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

import kestrel_m2  # noqa: F401  first: it adds M1 (home of kestrel_clean) to the import path
from kestrel_m2 import config
from kestrel_m2.analytics import sql_analyses


def warehouse():
    """An engine, or None when PostgreSQL or the analytics tables are not there."""
    try:
        engine = create_engine(config.DATABASE_URL)
        with engine.connect() as connection:
            connection.execute(text('SELECT 1 FROM analytics_a07_tool_category_rates LIMIT 1'))
        return engine
    except Exception:
        return None


ENGINE = warehouse()
NEEDS_ANALYTICS = unittest.skipIf(ENGINE is None, 'needs PostgreSQL and python -m kestrel_m2.analytics.run')


@NEEDS_ANALYTICS
class A7Tests(unittest.TestCase):
    def test_tool_category_rates_match_duckdb(self):
        calls = pd.read_sql_query('SELECT tool_id, tool_version, status FROM fact_tool_call', ENGINE)
        tools = pd.read_sql_query('SELECT tool_id, tool_version, category FROM dim_tool', ENGINE)
        expected = duckdb.sql("""
            SELECT t.category, count(*) AS attempts,
                   count(*) FILTER (WHERE c.status IN ('failure', 'timeout')) AS failures,
                   count(*) FILTER (WHERE c.status = 'denied') AS denials
            FROM calls c JOIN tools t USING (tool_id, tool_version) GROUP BY ALL ORDER BY category""").df()
        expected['failure_rate'] = expected.failures / expected.attempts
        expected['denial_rate'] = expected.denials / expected.attempts
        got = pd.read_sql_query('SELECT * FROM analytics_a07_tool_category_rates ORDER BY category', ENGINE)
        self.assertEqual(got.category.tolist(), expected.category.tolist())
        for column in ('attempts', 'failures', 'denials'):
            self.assertEqual(got[column].tolist(), expected[column].astype(int).tolist(), column)
        for column in ('failure_rate', 'denial_rate'):
            np.testing.assert_allclose(got[column], expected[column], rtol=1e-12, err_msg=column)
        ranked = expected.sort_values(['failure_rate', 'category'], ascending=[False, True]).category.tolist()
        self.assertEqual(got.sort_values('failure_rank').category.tolist(), ranked)


@NEEDS_ANALYTICS
class A9Tests(unittest.TestCase):
    def test_top_sessions_match_pandas_on_a_sample(self):
        got = pd.read_sql_query('SELECT * FROM analytics_a09_attempts_before_terminal ORDER BY rank', ENGINE)
        self.assertEqual(len(got), config.A09_TOP)
        terminal = pd.read_sql_query(
            'SELECT session_id, finished_at FROM fact_session WHERE finished_at IS NOT NULL', ENGINE)
        others = terminal.loc[~terminal.session_id.isin(got.session_id)].sample(500, random_state=7)
        sample = pd.concat([terminal.loc[terminal.session_id.isin(got.session_id)], others])
        calls = pd.read_sql_query(text('SELECT session_id, event_time_utc, retry_number FROM fact_tool_call '
                                       'WHERE session_id = ANY(:ids)'), ENGINE, params={'ids': sample.session_id.tolist()})
        before = calls.merge(sample, on='session_id').query('event_time_utc < finished_at')
        counted = before.groupby('session_id').agg(attempts=('event_time_utc', 'size'),
                                                   retries=('retry_number', lambda r: int((r > 0).sum())))

        top = counted.loc[got.session_id]
        self.assertEqual(top.attempts.tolist(), got.attempts_before_terminal.tolist())
        self.assertEqual(top.retries.tolist(), got.retries_before_terminal.tolist())
        rest = counted.reindex(others.session_id).attempts.fillna(0)
        self.assertLessEqual(rest.max(), got.attempts_before_terminal.iloc[-1])   # nobody in the sample beats the top 20


class DetectionTests(unittest.TestCase):
    def test_the_rules_never_read_the_labels(self):
        self.assertNotIn('incident_labels', sql_analyses.DETECTION_RULES)
        self.assertNotIn('label', sql_analyses.DETECTION_RULES.lower())


def spark_session():
    try:
        from kestrel_m2.analytics import run
        spark = run.session()
        run.load_views(spark)
        return spark
    except Exception:
        return None


@NEEDS_ANALYTICS
class BonusTests(unittest.TestCase):
    def test_a04_window_equals_self_join(self):
        spark = spark_session()
        if spark is None:
            self.skipTest('needs the Spark server (docker compose up -d spark)')
        from kestrel_m2.analytics.run import check_window_bonus
        self.assertGreater(check_window_bonus(spark), 0)    # raises if a single row differs


if __name__ == '__main__':
    unittest.main()
