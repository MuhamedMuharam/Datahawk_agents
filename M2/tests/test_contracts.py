"""Lab 4's record door and table gates, adapted to Kestrel."""
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pandera.pandas as pa
from pydantic import ValidationError

from kestrel_m2.contracts.models import ActivityEvent, PolicyVersion, EosRecord, StreamEvent
from kestrel_m2.contracts.door import admit, validation_reason
from kestrel_m2.contracts.zones import PipelineHalted, enforce


def event():
    return dict(event_id='ev_test', event_time='2026-03-31T12:00:00Z',
                ingest_time='2026-03-31T12:00:01Z', sequence_number=1,
                event_type='session.start', session_id='ss_test', tenant_id='tn_001',
                agent_id='ag_004', release_version='v3.0.1', sandbox_instance_id='sbx_test',
                status='ok')


class RecordTests(unittest.TestCase):
    def test_door_allows_m1_repairs_but_rejects_unusable_shape(self):
        row = event()
        row.update(status=None, latency_ms=-5, input_tokens=-2)
        parsed = ActivityEvent.model_validate(row)
        self.assertEqual(parsed.latency_ms, -5)
        self.assertEqual(ActivityEvent.model_validate({**row, 'sequence_number': '2'}).sequence_number, 2)
        with self.assertRaises(ValidationError):
            ActivityEvent.model_validate({**row, 'sequence_number': 'two'})

    def test_out_of_range_epoch_is_a_quarantinable_timestamp_error(self):
        _, rejected = admit([{**event(), 'event_time':'9999999999999'}], ActivityEvent, 'events.json')
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected.iloc[0].reason, 'MALFORMED_TIMESTAMP')

    def test_malformed_ids_remain_serializable_with_original_type_in_payload(self):
        rows = [{**event(), 'event_id': value, 'sequence_number':'two'}
                for value in ['ev_text', 123, {'bad': 'id'}]]
        _, rejected = admit(rows, ActivityEvent, 'events.json')
        self.assertTrue(all(isinstance(value, str) for value in rejected.record_id))
        self.assertEqual(json.loads(rejected.iloc[1].raw_payload)['event_id'], 123)
        with TemporaryDirectory() as folder:
            rejected.to_parquet(Path(folder)/'rejected.parquet', index=False)

    def test_conditional_fields_and_reason_priority(self):
        row = {**event(), 'event_type': 'tool.call', 'tool_id': None}
        with self.assertRaises(ValidationError) as caught:
            ActivityEvent.model_validate(row)
        self.assertEqual(validation_reason(caught.exception), 'MISSING_REQUIRED_FIELD')
        with self.assertRaises(ValidationError) as caught:
            ActivityEvent.model_validate({**event(), 'event_type': 'new.type'})
        self.assertEqual(validation_reason(caught.exception), 'INVALID_EVENT_TYPE')

    def test_unknown_agent_precedes_missing_tool_fields_with_reference_context(self):
        from kestrel_m2.contracts.door import validate_frame
        row = {**event(), 'agent_id': 'ag_999', 'event_type': 'tool.call',
               'source_file': 'events.json', 'source_line': 1}
        references = dict(agents=pd.DataFrame({'agent_id':['ag_004'],'release_version':['3.0.1']}),
                          tenants=pd.DataFrame({'tenant_id':['tn_001']}))
        _, rejected = validate_frame(pd.DataFrame([row]), ActivityEvent, 'events.json', 'event_id', references)
        self.assertEqual(rejected.iloc[0].reason, 'UNKNOWN_AGENT_ID')

    def test_admission_preserves_raw_and_does_not_stop_other_records(self):
        bad = {**event(), 'sequence_number': 'two'}
        good, rejected = admit([event(), bad], ActivityEvent, 'events.json')
        self.assertEqual(len(good), 1)
        self.assertEqual(rejected.iloc[0]['source_line'], 2)
        self.assertEqual(json.loads(rejected.iloc[0]['raw_payload'])['sequence_number'], 'two')
        self.assertEqual(rejected.iloc[0]['reason'], 'SCHEMA_VIOLATION')

    def test_optional_network_and_eos_are_separate_shapes(self):
        policy = PolicyVersion.model_validate(dict(sandbox_profile_id='sp_test', policy_version=1,
            valid_from='2026-01-01T00:00:00Z', valid_to=None, allowed_tools=[],
            filesystem={'read_scope': [], 'write_scope': []},
            resources={'max_runtime_s': 10, 'max_memory_mb': 100}, escalation_allowed=False))
        self.assertIsNone(policy.network)
        eos = dict(event_type='EOS', event_time='2026-04-01T00:32:00Z', producer_id='replay-1')
        EosRecord.model_validate(eos)
        with self.assertRaises(ValidationError):
            StreamEvent.model_validate(eos)


class ZoneTests(unittest.TestCase):
    def setUp(self):
        self.schema = pa.DataFrameSchema({
            'event_id': pa.Column(str, unique=True),
            'value': pa.Column(int, pa.Check.ge(0)),
        }, strict=True, coerce=False)
        self.frame = pd.DataFrame({'event_id': [f'ev_{i}' for i in range(20)], 'value': [1]*20})

    def test_one_bad_row_is_quarantined_at_exactly_five_percent(self):
        self.frame.loc[3, 'value'] = -1
        good, rejects, failures = enforce(self.schema, self.frame, 'demo.json', 'event_id')
        self.assertEqual((len(good), len(rejects)), (19, 1))
        self.assertEqual(rejects.iloc[0]['reason'], 'INVALID_NUMERIC_RANGE')
        self.assertEqual(set(failures['index']), {3})

    def test_more_than_five_percent_halts(self):
        self.frame.loc[[0, 1], 'value'] = -1
        with self.assertRaises(PipelineHalted) as caught:
            enforce(self.schema, self.frame, 'demo.json', 'event_id')
        self.assertEqual(len(caught.exception.rejects), 2)

    def test_missing_column_and_wrong_dtype_halt_instead_of_repair(self):
        for frame in [self.frame.rename(columns={'value':'renamed'}),
                      self.frame.assign(value='1')]:
            with self.subTest(columns=frame.columns):
                with self.assertRaises(PipelineHalted):
                    enforce(self.schema, frame, 'demo.json', 'event_id')

    def test_duplicate_column_names_halt(self):
        frame = pd.concat([self.frame, self.frame[['value']]], axis=1)
        with self.assertRaises(PipelineHalted):
            enforce(self.schema, frame, 'demo.json', 'event_id')

    def test_duplicate_keys_quarantine_both_copies_like_lab4(self):
        frame = pd.concat([self.frame, self.frame], ignore_index=True)
        with self.assertRaises(PipelineHalted) as caught:
            enforce(self.schema, frame, 'demo.json', 'event_id')
        self.assertEqual(len(caught.exception.rejects), 40)
        self.assertEqual(set(caught.exception.rejects.reason), {'DUPLICATE_EVENT_ID'})

    def test_stale_and_empty_batches_halt(self):
        from kestrel_m2.contracts.schemas import batch_gate
        frame = pd.DataFrame({'event_time_utc': pd.to_datetime(['2026-01-01'], utc=True)})
        for candidate in [frame, frame.iloc[:0]]:
            with self.assertRaises(PipelineHalted):
                enforce(batch_gate('event_time_utc'), candidate, 'demo.json')

    def test_project_reference_schema_accepts_m1_types(self):
        from kestrel_clean import read, clean
        from kestrel_m2.contracts.schemas import curated_schema
        tenants = clean.clean_tenants(read.read_tenants(), clean.StepLog())
        curated_schema('tenants').validate(tenants, lazy=True)


class ProjectBoundaryTests(unittest.TestCase):
    def test_quarantining_a_start_rechecks_its_terminal_and_cumulative_share(self):
        from kestrel_m2 import config
        from kestrel_m2.contracts.schemas import curated_schema
        frame = pd.read_parquet(config.M2_DIR/'fixtures/broken/valid_activity.parquet')
        terminal = frame.iloc[[0]].copy()
        terminal['event_type'] = 'session.end'
        terminal['event_id'] = 'ev_terminal_synthetic'
        terminal['source_line'] = 21
        terminal['event_time_utc'] += pd.Timedelta(seconds=1)
        frame = pd.concat([frame,terminal],ignore_index=True)
        frame.loc[0,'sequence_number'] = 0
        with self.assertRaises(PipelineHalted) as caught:
            enforce(curated_schema('activity'), frame, 'synthetic.parquet', 'event_id')
        self.assertEqual(len(caught.exception.rejects), 2)
        self.assertIn('ORPHAN_EVENT', set(caught.exception.rejects.reason))

    def test_warehouse_time_dimension_mirrors_postgres_constraints(self):
        from kestrel_m2.contracts.schemas import warehouse_schema
        contract = warehouse_schema('dim_time', {})
        for values in [(24, 0, 2400), (23, 61, 2361), (12, 30, 1231)]:
            frame = pd.DataFrame(dict(hour=[values[0]],minute=[values[1]],
                                      time_key=[values[2]],hour_band=['synthetic']))
            with self.assertRaises(pa.errors.SchemaErrors):
                contract.validate(frame, lazy=True)

    def test_label_schema_checks_uniqueness_without_reading_held_out_data(self):
        from kestrel_m2.contracts.schemas import incident_label_schema
        from kestrel_m2.contracts.models import IncidentLabel
        row = dict(label_id='label_synthetic_1', session_id='ss_synthetic', label='benign',
                   attack_stage=None, technique_ids=None, labelled_by='synthetic-test',
                   labelled_at='2026-04-01T00:00:00Z', notes=None)
        IncidentLabel.model_validate(row)
        frame = pd.DataFrame([{**row, 'source_file':'synthetic.csv', 'source_line':2},
                              {**row, 'label_id':'label_synthetic_2', 'source_file':'synthetic.csv', 'source_line':3}])
        frame['labelled_at'] = pd.to_datetime(frame.labelled_at, utc=True)
        with self.assertRaises(pa.errors.SchemaErrors):
            incident_label_schema().validate(frame, lazy=True)

    def test_m1_semantic_failures_also_trigger_the_batch_cap(self):
        from kestrel_clean import read
        from kestrel_m2.contracts.zones import clean_batch
        from kestrel_clean.clean import REJECT_COLUMNS
        bronze = {'tenants': read.read_tenants(), 'model_pricing': read.read_model_pricing()}
        bronze['model_pricing'].loc[0, 'currency'] = 'EUR'
        with TemporaryDirectory() as folder:
            with self.assertRaises(PipelineHalted) as caught:
                clean_batch(bronze, bronze, pd.DataFrame(columns=REJECT_COLUMNS), folder)
            self.assertIn('cumulative', str(caught.exception))
            self.assertEqual(len(caught.exception.rejects), 1)
            self.assertTrue(list(Path(folder).rglob('*.jsonl')))

    def test_corrupt_policy_bridge_halts_without_changing_permissions(self):
        from unittest.mock import patch
        from kestrel_clean import read, clean
        from kestrel_m2.contracts.zones import clean_batch
        from kestrel_m2 import config
        bronze = dict(tenants=read.read_tenants(), model_pricing=read.read_model_pricing(),
                      **read.read_policies())
        originals = dict(bronze)
        native = json.loads((config.DATA_DIR/'sandbox_policies.json').read_text())
        originals['policies'] = pd.DataFrame([dict(source_file='sandbox_policies.json',
                source_line=i, raw_record=record) for i, record in enumerate(native, 1)])
        real_cleaner = clean.clean_policies
        for renamed in (False, True):
            def corrupt(frames, log):
                cleaned = real_cleaner(frames, log)
                if renamed:
                    cleaned['policy_ports'] = cleaned['policy_ports'].rename(columns={'policy_version':'renamed'})
                else:
                    cleaned['policy_ports'].loc[0, 'denied_port'] = -1
                return cleaned
            with self.subTest(renamed=renamed), TemporaryDirectory() as folder, \
                    patch.object(clean, 'clean_policies', side_effect=corrupt):
                with self.assertRaises(PipelineHalted) as caught:
                    clean_batch(originals, bronze, pd.DataFrame(columns=clean.REJECT_COLUMNS), folder)
                rejected = caught.exception.rejects
                self.assertFalse(caught.exception.failures.empty)
                self.assertEqual(len(rejected), 0 if renamed else 1)
                if not renamed:
                    payload = json.loads(rejected.iloc[0].raw_payload)
                    self.assertTrue(all(port > 0 for port in payload['network']['denied_ports']))

    def test_kafka_hook_rejects_bad_json_raw_text_and_accepts_eos(self):
        from kestrel_m2.contracts.door import validate_message
        model, rejected = validate_message(b'{broken', 'kestrel.agent.events', 1)
        self.assertIsNone(model)
        self.assertEqual(rejected['reason'], 'UNPARSEABLE_RECORD')
        model, rejected = validate_message(json.dumps({**event(), 'stated_goal': 'free text'}), 'topic', 2)
        self.assertIsNone(model)
        self.assertEqual(rejected['reason'], 'SCHEMA_VIOLATION')
        model, rejected = validate_message(json.dumps(dict(event_type='EOS',
            event_time='2026-04-01T00:32:00Z', producer_id='replay-1')), 'topic', 3)
        self.assertIsNone(rejected)
        self.assertEqual(model.event_type, 'EOS')

    def test_warehouse_references_are_required_and_versions_are_checked(self):
        from kestrel_m2.contracts.schemas import warehouse_schema
        with self.assertRaises(ValueError):
            warehouse_schema('dim_agent', {})
        tenants = pd.DataFrame({'tenant_id': ['tn_001']})
        frame = pd.DataFrame(dict(agent_sk=[1], agent_id=['ag_004'], release_version=['3.0.1'],
            tenant_id=['tn_unknown'], agent_type=['ops'], sandbox_profile_id=['sp_ops'],
            valid_from=pd.to_datetime(['2026-01-01'], utc=True),
            valid_to=pd.to_datetime([None], utc=True)))
        contract = warehouse_schema('dim_agent', {'dim_tenant': tenants})
        with self.assertRaises(pa.errors.SchemaErrors):
            contract.validate(frame, lazy=True)
        frame['tenant_id'] = 'tn_001'
        contract.validate(frame, lazy=True)

    def test_original_raw_payload_survives_table_quarantine_and_replay(self):
        from kestrel_m2.contracts.door import write_quarantine
        frame = pd.DataFrame(dict(source_file=['events.json']*20, source_line=range(1,21),
                                  event_id=[f'ev_{i}' for i in range(20)], value=[1]*20))
        raw = frame.assign(value='raw original')
        frame.loc[0, 'value'] = -1
        schema = pa.DataFrameSchema(dict(source_file=pa.Column(str), source_line=pa.Column(int),
                event_id=pa.Column(str), value=pa.Column(int, pa.Check.ge(0))), strict=True)
        good, rejected, _ = enforce(schema, frame, 'events.json', 'event_id', raw=raw)
        self.assertEqual(json.loads(rejected.iloc[0].raw_payload)['value'], 'raw original')
        with TemporaryDirectory() as folder:
            write_quarantine(rejected, folder)
            write_quarantine(rejected, folder)
            lines = (Path(folder)/'events.json/records.jsonl').read_text().splitlines()
            self.assertEqual(len(lines), 1)
            self.assertEqual(len(good) + len(lines), len(frame))

    def test_nested_source_shape_survives_m1_flattening(self):
        from kestrel_m2.contracts.door import restore_raw_payloads
        raw = {'alert_id': 'al_bad', 'destination': {'host': 'example.test', 'port': -1}}
        originals = {'siem_alerts': pd.DataFrame([dict(source_file='siem_alerts.json',
                      source_line=1, raw_record=raw)])}
        rejected = pd.DataFrame([dict(source_file='siem_alerts.json', source_line=1,
                    record_id='al_bad', reason='INVALID_NUMERIC_RANGE', raw_payload='{}')])
        restored = restore_raw_payloads(rejected, originals)
        self.assertEqual(json.loads(restored.iloc[0].raw_payload), raw)


class BrokenInputTests(unittest.TestCase):
    def test_broken_fixtures_fail_with_nonzero_exit_and_publish_nothing(self):
        import os
        import subprocess
        import sys
        from kestrel_m2 import config
        for name, reason in [('renamed_column', None), ('malformed_timestamps','MALFORMED_TIMESTAMP'),
                             ('duplicate_batch','DUPLICATE_EVENT_ID')]:
            with self.subTest(fixture=name), TemporaryDirectory() as folder:
                env = {**os.environ, 'KESTREL_OUTPUT_DIR': folder}
                result = subprocess.run([sys.executable, '-m', 'kestrel_m2.run_batch', '--no-db',
                    '--check-fixture', str(config.M2_DIR/'fixtures/broken'/f'{name}.parquet')],
                    env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn('HALTED:', result.stderr)
                report = Path(folder)/'contract_demos'/name
                self.assertEqual(json.loads((report/'contracts_report.json').read_text())['status'], 'halted')
                self.assertFalse((Path(folder)/'m1/canonical_activity.parquet').exists())
                self.assertFalse((Path(folder)/'silver').exists())
                if reason:
                    rows = [json.loads(line) for p in (report/'quarantine').rglob('*.jsonl')
                            for line in p.read_text().splitlines()]
                    self.assertTrue(rows)
                    self.assertEqual({row['reason'] for row in rows}, {reason})
