"""Task 2 warehouse: dimensions, COPY values, settings. Fast, no database needed.

The full load, checked against the database, is the run-twice test: test_idempotency.py.
Run from the repository root:  PYTHONPATH=M1:M2 python -m unittest discover -s M2/tests
"""
import json
import unittest
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from kestrel_clean import clean, read
from kestrel_clean.integrate import CANONICAL_COLUMNS
from kestrel_m2 import config
from kestrel_m2.catalog.source_catalog import catalogue_files
from kestrel_m2.warehouse import dimensions as dims
from kestrel_m2.warehouse.load import copy_rows


def reference_silver():
    """The small silver tables, cleaned by M1 from the pack's reference files."""
    log = clean.StepLog()
    tenants = clean.clean_tenants(read.read_tenants(config.DATA_DIR), log)
    prices = clean.clean_model_pricing(read.read_model_pricing(config.DATA_DIR), log)
    policies = clean.clean_policies(read.read_policies(config.DATA_DIR), log)
    agents, _ = clean.clean_agents(read.read_agents(config.DATA_DIR), tenants, policies['policies'], prices, log)
    tools, _, _ = clean.clean_tools(read.read_tools(config.DATA_DIR), log)
    return dict(tenants=tenants, agents=agents, tools=tools, **policies)


class DimensionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.silver = reference_silver()

    def test_tenants_are_canonical(self):
        self.assertEqual(len(dims.dim_tenant(self.silver)), 5)
        self.assertNotIn('tn_004', set(dims.dim_agent(self.silver).tenant_id))   # alias of tn_003

    def test_one_row_per_agent_version_with_descriptive_columns(self):
        agents = dims.dim_agent(self.silver)
        self.assertFalse(agents.duplicated(['agent_id', 'release_version']).any())
        self.assertTrue({'agent_name', 'model_id', 'autonomy_level', 'is_deprecated'} <= set(agents.columns))

    def test_policy_keeps_declared_and_effective_validity(self):
        policy = dims.dim_policy(self.silver).set_index(['sandbox_profile_id', 'policy_version'])
        research_v2 = policy.loc[('sp_research_std', 2)]
        self.assertEqual(research_v2.valid_to, pd.Timestamp('2026-02-01', tz='UTC'))       # as written
        self.assertEqual(research_v2.effective_to, pd.Timestamp('2026-01-25', tz='UTC'))   # v3 starts then

    def test_calendar_has_every_day_and_the_unknown_date(self):
        days = dims.dim_date(pd.to_datetime(['2026-01-30T23:59:28Z', '2026-03-31T10:00:00Z']))
        self.assertEqual(len(days), 63)                      # 30 Jan .. 1 Apr, plus date_key 0
        self.assertEqual(days.loc[days.date_key.eq(20260130), 'date'].iloc[0], date(2026, 1, 30))
        self.assertEqual({0, 20260401} - set(days.date_key), set())
        sunday = days.set_index('date_key').loc[20260315]
        self.assertEqual((sunday.month_name, sunday.day_name, sunday.is_weekend), ('March', 'Sunday', False))
        self.assertTrue(days.set_index('date_key').loc[20260313, 'is_weekend'])    # a Friday
        minutes = dims.dim_time()
        self.assertEqual(len(minutes), 1440)
        self.assertEqual(minutes.set_index('time_key').loc[1359, 'hour_band'], '12-17')


class LoadTests(unittest.TestCase):
    def test_copy_keeps_nulls_lists_json_and_refuses_to_lose_nanoseconds(self):
        class Cursor:
            @contextmanager
            def copy(self, statement):
                yield self
            def write_row(self, values):
                self.values = values
        frame = pd.DataFrame({'count': pd.Series([None], dtype='Int64'), 'items': [['one', 'two']],
                              'raw_payload': [{'original': None}],
                              'at': pd.to_datetime(['2026-02-01T00:00:00.000001Z'])})
        cursor = Cursor()
        copy_rows(cursor, 'stage', frame)
        self.assertIsNone(cursor.values[0])
        self.assertEqual(cursor.values[1], ['one', 'two'])
        self.assertEqual(cursor.values[2].obj, {'original': None})
        self.assertEqual(cursor.values[3].microsecond, 1)
        frame['at'] = pd.to_datetime(['2026-02-01T00:00:00.000000001Z'])
        with self.assertRaisesRegex(ValueError, 'lose nanoseconds'):
            copy_rows(cursor, 'stage', frame)

    def test_catalogue_hashes_are_stable_and_rows_are_records(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'sample.csv').write_text('id,note\n1,"two\nlines"\n2,plain\n')
            (root / 'alerts.json').write_text(json.dumps({'alerts': [{'id': 1}, {'id': 2}]}))
            (root / 'copy.csv').write_bytes((root / 'sample.csv').read_bytes())
            files = [root / 'sample.csv', root / 'alerts.json', root / 'copy.csv']
            first, second = catalogue_files(files, root), catalogue_files(files, root)
            self.assertEqual(first.sha256.tolist(), second.sha256.tolist())
            self.assertEqual(first.row_count.tolist(), [2, 2, 2])         # records, not lines
            self.assertEqual(first.is_duplicate.tolist(), [False, False, True])
            self.assertEqual(first.path.tolist(), ['sample.csv', 'alerts.json', 'copy.csv'])


class SettingsTests(unittest.TestCase):
    def test_natural_keys_topics_and_paths(self):
        self.assertEqual(config.TABLE_KEYS['dim_agent'], ('agent_id', 'release_version'))
        self.assertEqual(config.TABLE_KEYS['dim_policy'], ('sandbox_profile_id', 'policy_version'))
        self.assertEqual(len(config.WAREHOUSE_KEYS), 21)
        self.assertEqual(config.TOPICS, ('kestrel.agent.events', 'kestrel.agent.events.curated',
                                         'kestrel.agent.events.rejected'))
        self.assertEqual(config.CURATED_COLUMNS, (*CANONICAL_COLUMNS, 'event_date'))
        self.assertEqual(config.CANONICAL_PATH, config.OUTPUT_DIR / 'canonical_activity.parquet')


if __name__ == '__main__':
    unittest.main()
