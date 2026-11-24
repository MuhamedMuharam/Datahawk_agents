"""Task 1 contracts: the door (records.py), the table checks (tables.py), quarantine.py.

Fast: uses the small files in broken_inputs/ and the pack's small reference files, not the full pack.
Run from M2/, with the environment active:  python -m unittest discover -s tests
"""
import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

import kestrel_m2  # noqa: F401  first: it adds M1 (home of kestrel_clean) to the import path
from kestrel_clean.config import REJECT_REASONS
from kestrel_m2 import config
from kestrel_m2.contracts.quarantine import (PipelineHalted, RejectReason, first_reason,
                                             halt_if_too_many, write_quarantine)
from kestrel_m2.contracts.records import (ActivityEvent, EosRecord, PolicyVersion, StreamEvent,
                                          check_columns, check_frame, reason_for)
from kestrel_m2.contracts.tables import Activity, check_table, fill_known
from kestrel_m2.run_batch import reference_tables, write_for_spark

M2 = Path(__file__).resolve().parents[1]
BROKEN_INPUTS = M2 / 'broken_inputs'

EVENT = dict(event_id='ev_1', event_time='2026-03-31T10:00:00Z', ingest_time='2026-03-31T10:00:01Z',
             sequence_number='2', event_type='tool.call', session_id='ss_1', tenant_id='tn_001',
             agent_id='ag_001', release_version='v1.0', sandbox_instance_id='sb_1', status='success',
             tool_id='tl_001', tool_version='1.0')


def door_reason(model, record):
    try:
        model.model_validate(record)
        return None
    except Exception as error:   # ValidationError
        return reason_for(error)


class DoorTests(unittest.TestCase):
    """Pydantic, one record at a time."""

    def test_lax_mode_converts_text_numbers_and_keeps_dirty_content(self):
        event = ActivityEvent.model_validate(EVENT)
        self.assertEqual(event.sequence_number, 2)          # "2" -> 2
        self.assertEqual(event.release_version, 'v1.0')     # dirty, M1 repairs it later

    def test_each_kind_of_broken_record_gets_one_reason(self):
        self.assertEqual(door_reason(ActivityEvent, {**EVENT, 'sequence_number': 'two'}), 'SCHEMA_VIOLATION')
        self.assertEqual(door_reason(ActivityEvent, {**EVENT, 'event_type': 'tool.called'}), 'INVALID_EVENT_TYPE')
        self.assertEqual(door_reason(ActivityEvent, {**EVENT, 'tool_id': None}), 'MISSING_REQUIRED_FIELD')
        self.assertEqual(door_reason(ActivityEvent, {**EVENT, 'agent_id': 'agent-1'}), 'UNKNOWN_AGENT_ID')
        self.assertEqual(door_reason(ActivityEvent, {**EVENT, 'event_time': '9' * 13}), 'MALFORMED_TIMESTAMP')
        self.assertEqual(door_reason(ActivityEvent, {**EVENT, 'surprise': 1}), 'SCHEMA_VIOLATION')

    def test_nested_policy_is_checked_in_its_original_shape(self):
        policy = json.loads((config.DATA_DIR / 'sandbox_policies.json').read_text())[0]
        self.assertIsNone(door_reason(PolicyVersion, policy))
        broken = {**policy, 'resources': {'max_runtime_s': 'long', 'max_memory_mb': 512}}
        self.assertEqual(door_reason(PolicyVersion, broken), 'SCHEMA_VIOLATION')

    def test_changed_columns_halt_the_file(self):
        frame = pd.DataFrame([{**EVENT, 'source_file': 'x', 'source_line': 1}])
        check_columns(frame, ActivityEvent, 'x')
        with self.assertRaisesRegex(PipelineHalted, 'columns changed'):
            check_columns(frame.rename(columns={'event_type': 'event_kind'}), ActivityEvent, 'x')

    def test_check_frame_returns_the_failed_rows_only(self):
        frame = pd.DataFrame([EVENT, {**EVENT, 'event_id': 'ev_2', 'event_type': 'nope'}])
        self.assertEqual(check_frame(frame, ActivityEvent), {1: 'INVALID_EVENT_TYPE'})

    def test_stream_message_models(self):
        self.assertEqual(door_reason(StreamEvent, {**EVENT, 'stated_goal': 'raw text'}), 'SCHEMA_VIOLATION')
        self.assertIsNone(door_reason(StreamEvent, EVENT))
        self.assertIsNone(door_reason(EosRecord, {'event_type': 'EOS', 'event_time': 1, 'producer_id': 'p'}))


class TableTests(unittest.TestCase):
    """Pandera, the whole table, on a valid 20-row silver activity file."""

    @classmethod
    def setUpClass(cls):
        fill_known(reference_tables(config.DATA_DIR))
        cls.valid = pd.read_parquet(BROKEN_INPUTS / 'valid_activity.parquet')

    def test_valid_table_passes(self):
        accepted, failed, _ = check_table('activity', Activity, self.valid)
        self.assertEqual((len(accepted), failed), (20, {}))

    def test_one_bad_row_is_quarantined_and_the_rest_is_kept(self):
        frame = self.valid.copy()
        frame.loc[3, 'latency_ms'] = -5
        accepted, failed, cases = check_table('activity', Activity, frame)
        self.assertEqual(failed, {3: 'INVALID_NUMERIC_RANGE'})
        self.assertEqual(len(accepted), 19)
        self.assertIn('latency_ms', cases.column.tolist())

    def test_removing_a_start_also_removes_its_events(self):
        start = self.valid.iloc[0]
        child = start.copy()
        child['event_id'], child['event_type'], child['sequence_number'] = 'ev_child', 'session.end', 2
        frame = pd.concat([self.valid, child.to_frame().T.astype(self.valid.dtypes)], ignore_index=True)
        frame.loc[0, 'latency_ms'] = -1          # the start breaks a rule ...
        _, failed, _ = check_table('activity', Activity, frame)
        self.assertEqual(failed[0], 'INVALID_NUMERIC_RANGE')
        self.assertEqual(failed[20], 'ORPHAN_EVENT')   # ... so its end becomes an orphan

    def test_finish_before_start_passes_only_when_m1_flagged_it(self):
        frame = self.valid.copy()
        frame.loc[0, ['event_type', 'status', 'tool_id', 'tool_version']] = ['tool.call', 'success', 'tl_calendar', '0.2.0']
        frame.loc[0, 'finished_at_utc'] = frame.loc[0, 'event_time_utc'] - pd.Timedelta(seconds=1)
        frame = pd.concat([frame, self.valid.iloc[[0]]], ignore_index=True)   # keep its session.start
        frame.loc[20, 'event_id'] = 'ev_start_copy'
        frame.loc[0, 'session_id'] = frame.loc[20, 'session_id']
        _, failed, _ = check_table('activity', Activity, frame)
        self.assertEqual(failed.get(0), 'SCHEMA_VIOLATION')
        frame.loc[0, 'quality_flags'] = 'FINISHED_BEFORE_START'
        _, failed, _ = check_table('activity', Activity, frame)
        self.assertNotIn(0, failed)

    def test_batch_rules_halt(self):
        with self.assertRaisesRegex(PipelineHalted, 'columns changed'):
            check_table('activity', Activity, self.valid.rename(columns={'event_type': 'event_kind'}))
        stale = self.valid.assign(event_time_utc=self.valid.event_time_utc - pd.Timedelta(days=30))
        with self.assertRaisesRegex(PipelineHalted, 'batch_is_fresh'):
            check_table('activity', Activity, stale)


class QuarantineTests(unittest.TestCase):
    def test_reasons_are_m1s_list_in_m1s_priority_order(self):
        self.assertEqual([reason.value for reason in RejectReason], REJECT_REASONS)
        self.assertEqual(first_reason(['SCHEMA_VIOLATION', 'DUPLICATE_EVENT_ID']), 'DUPLICATE_EVENT_ID')
        self.assertIsNone(first_reason([]))
        with self.assertRaises(ValueError):
            first_reason(['NOT_A_REASON'])

    def test_more_than_five_percent_invalid_halts_but_duplicates_do_not_count(self):
        received = pd.DataFrame({'received': [100]}, index=['f.csv'])
        rejects = lambda reasons: pd.DataFrame({'source_file': 'f.csv', 'reason': reasons})
        halt_if_too_many(received, rejects(['SCHEMA_VIOLATION'] * 5))          # exactly 5%: ok
        halt_if_too_many(received, rejects(['DUPLICATE_EVENT_ID'] * 50))       # dedup: ok
        with self.assertRaises(PipelineHalted):
            halt_if_too_many(received, rejects(['SCHEMA_VIOLATION'] * 6))

    def test_quarantine_is_replaced_not_appended(self):
        rejects = pd.DataFrame([dict(source_file='tenants.csv', source_line=2, record_id='tn_x',
                                     reason='SCHEMA_VIOLATION', raw_payload='{}')])
        with TemporaryDirectory() as folder:
            write_quarantine(rejects, folder)
            write_quarantine(rejects, folder)
            self.assertEqual(len(pd.read_csv(Path(folder) / 'tenants.csv')), 1)


class OutputTests(unittest.TestCase):
    """The canonical copy for Spark: microseconds, and never a silently truncated timestamp."""

    def test_microsecond_copy_is_lossless(self):
        import pyarrow as pa, pyarrow.parquet as pq
        frame = pd.DataFrame({'event_time_utc': pd.to_datetime([1_700_000_000_123_456_000], utc=True)})
        with TemporaryDirectory() as folder:
            write_for_spark(frame, Path(folder) / 'canonical.parquet')
            table = pq.read_table(Path(folder) / 'canonical.parquet')
            self.assertEqual(table.schema.field('event_time_utc').type, pa.timestamp('us', tz='UTC'))
            self.assertEqual(table.column('event_time_utc').to_pylist(), frame.event_time_utc.tolist())

    def test_nanoseconds_are_never_silently_dropped(self):
        import pyarrow as pa
        frame = pd.DataFrame({'event_time_utc': pd.to_datetime([1_700_000_000_123_456_789], utc=True)})
        with TemporaryDirectory() as folder, self.assertRaises(pa.ArrowInvalid):
            write_for_spark(frame, Path(folder) / 'canonical.parquet')


class BrokenInputTests(unittest.TestCase):
    """The deliberately broken files make the real command exit with code 2."""

    def run_broken_input(self, name, output):
        env = {**os.environ, 'KESTREL_OUTPUT_DIR': output, 'KESTREL_DATA_DIR': str(config.DATA_DIR)}
        return subprocess.run([sys.executable, '-m', 'kestrel_m2.run_batch', '--check-broken-input',
                               str(BROKEN_INPUTS / name)], cwd=M2, env=env, capture_output=True, text=True)

    def test_each_broken_input_fails_the_expected_way(self):
        expected = {'valid_activity.parquet': (0, 'Passed'),
                    'renamed_column.parquet': (2, 'columns changed'),
                    'malformed_timestamps.parquet': (2, 'MALFORMED_TIMESTAMP'),
                    'duplicate_batch.parquet': (2, 'DUPLICATE_EVENT_ID')}
        with TemporaryDirectory() as output:
            for name, (code, text) in expected.items():
                with self.subTest(name):
                    result = self.run_broken_input(name, output)
                    self.assertEqual(result.returncode, code, result.stderr)
                    self.assertIn(text, result.stdout + result.stderr)
                    if code:
                        report = Path(output) / 'broken_inputs' / Path(name).stem / 'contracts_report.json'
                        self.assertEqual(json.loads(report.read_text())['status'], 'halted')
                        self.assertFalse((Path(output) / 'silver').exists())   # nothing published


if __name__ == '__main__':
    unittest.main()
