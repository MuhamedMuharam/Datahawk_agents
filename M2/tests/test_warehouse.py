"""Lab 5 grain, joins and calendar checks for warehouse transformations."""
import json
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from contextlib import contextmanager

import pandas as pd

from kestrel_m2.warehouse.dims import calendar_dimensions, reference_dimensions
from kestrel_m2.catalog.source_catalog import catalogue_files
from kestrel_m2.warehouse.load import copy_rows, validate_table
from kestrel_m2.warehouse.frames import typed_frame
from kestrel_m2.contracts.zones import PipelineHalted


class WarehouseTransformTests(unittest.TestCase):
    def test_copy_preserves_nulls_arrays_json_and_refuses_timestamp_loss(self):
        class Cursor:
            @contextmanager
            def copy(self, statement):
                yield self
            def write_row(self, values):
                self.values = values
        frame = pd.DataFrame({'count': pd.Series([None], dtype='Int64'),
                              'items': [['one','two']], 'raw_payload': [{'original': None}],
                              'at': pd.to_datetime(['2026-02-01T00:00:00.000001Z'])})
        cursor = Cursor()
        copy_rows(cursor, 'test_stage', frame)
        self.assertIsNone(cursor.values[0])
        self.assertEqual(cursor.values[1], ['one','two'])
        self.assertEqual(cursor.values[2].obj, {'original': None})
        self.assertEqual(cursor.values[3].microsecond, 1)
        frame['at'] = pd.to_datetime(['2026-02-01T00:00:00.000000001Z'])
        with self.assertRaisesRegex(ValueError, 'lose nanoseconds'):
            copy_rows(cursor, 'test_stage', frame)

    def test_warehouse_contract_halts_with_boundary_payload_and_closed_reason(self):
        frame = typed_frame('dim_tenant', pd.DataFrame([{'tenant_id': None}]))
        with self.assertRaises(PipelineHalted) as failure:
            validate_table('dim_tenant', frame, {})
        self.assertEqual(failure.exception.rejects.reason.tolist(), ['MISSING_REQUIRED_FIELD'])
        self.assertEqual(failure.exception.rejects.source_file.tolist(), ['warehouse/dim_tenant'])
        self.assertEqual(json.loads(failure.exception.rejects.raw_payload.iloc[0])['tenant_id'], None)
        self.assertFalse(failure.exception.failures.empty)

    def test_calendar_includes_actual_utc_days_empty_days_and_unknown_bucket(self):
        dates, times = calendar_dimensions(pd.to_datetime(['2026-01-30T23:59:28Z','2026-03-31T10:00:00Z']))
        self.assertEqual(len(times), 1440)
        self.assertEqual(len(dates), 63)
        self.assertEqual(dates.loc[dates.date_key.eq(20260130), 'date'].iloc[0], date(2026,1,30))
        self.assertIn(20260401, set(dates.date_key))
        self.assertIn(0, set(dates.date_key))
        self.assertEqual(times.loc[times.time_key.eq(2359),'minute'].iloc[0],59)

    def test_catalogue_hash_and_metadata_are_stable_and_rows_are_records(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root/'sample.csv').write_text('id,note\n1,"two\nlines"\n2,plain\n')
            (root/'alerts.json').write_text(json.dumps({'alerts':[{'id':1},{'id':2}]}))
            first = catalogue_files([root/'sample.csv',root/'alerts.json'], root, 'raw')
            second = catalogue_files([root/'sample.csv',root/'alerts.json'], root, 'raw')
            self.assertEqual(first.set_index('path').sha256.to_dict(), second.set_index('path').sha256.to_dict())
            self.assertEqual(set(first.row_count), {2})
            self.assertTrue(all(len(value)==64 for value in first.sha256))
            self.assertTrue(first.path.str.startswith('raw/').all())

    def test_reference_dimensions_use_canonical_tenants_and_effective_policy_windows(self):
        from kestrel_clean import read, clean
        log = clean.StepLog()
        tenants = clean.clean_tenants(read.read_tenants(),log)
        prices = clean.clean_model_pricing(read.read_model_pricing(),log)
        policies = clean.clean_policies(read.read_policies(),log)
        agents, _ = clean.clean_agents(read.read_agents(),tenants,policies['policies'],prices,log)
        tools, _, _ = clean.clean_tools(read.read_tools(),log)
        silver = dict(tenants=tenants,agents=agents,tools=tools,**policies)
        dims = reference_dimensions(silver)
        self.assertEqual(len(dims['dim_tenant']), 5)
        self.assertNotIn('tn_004', set(dims['dim_agent'].tenant_id))
        row = dims['dim_policy'].query("sandbox_profile_id == 'sp_research_std' and policy_version == 2").iloc[0]
        self.assertEqual(row.valid_to, pd.Timestamp('2026-01-25',tz='UTC'))
        self.assertFalse(dims['dim_agent'].duplicated(['agent_id','release_version']).any())
