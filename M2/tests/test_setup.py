"""Phase 0 interfaces; no Docker required."""
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from kestrel_clean.config import REJECT_REASONS
from kestrel_clean.integrate import CANONICAL_COLUMNS
from kestrel_m2 import config
from kestrel_m2.contracts.reasons import RejectReason, first_reason
from kestrel_m2.run_batch import prepare_input


class SetupTests(unittest.TestCase):
    def test_reason_order_and_priority_match_m1(self):
        self.assertEqual([reason.value for reason in RejectReason], REJECT_REASONS)
        self.assertEqual(first_reason(['SCHEMA_VIOLATION', 'DUPLICATE_EVENT_ID']),
                         'DUPLICATE_EVENT_ID')
        self.assertIsNone(first_reason([]))
        with self.assertRaises(ValueError):
            first_reason(['NOT_A_REASON'])

    def test_shared_paths_topics_and_columns(self):
        self.assertEqual(config.TOPICS, ('kestrel.agent.events',
                         'kestrel.agent.events.curated', 'kestrel.agent.events.rejected'))
        self.assertEqual(config.KAFKA_PARTITIONS, 3)
        self.assertEqual(config.CONSUMER_GROUP, 'datahawk-consumer')
        self.assertEqual(config.CURATED_COLUMNS, (*CANONICAL_COLUMNS, 'event_date'))
        self.assertEqual(config.PARQUET_ACTIVITY_DIR, config.OUTPUT_DIR / 'parquet/activity')
        self.assertEqual(config.M1_CANONICAL_PATH.name, 'canonical_activity.parquet')
        self.assertEqual(config.TABLE_KEYS['dim_agent'], ('agent_id', 'release_version'))
        self.assertEqual(config.TABLE_KEYS['dim_policy'],
                         ('sandbox_profile_id', 'policy_version'))
        self.assertEqual(len(config.TABLE_KEYS), 18)

    def test_m1_nanosecond_parquet_becomes_lossless_spark_input(self):
        with TemporaryDirectory() as folder:
            canonical = Path(folder) / 'canonical_activity.parquet'
            output = Path(folder) / 'spark/canonical_activity.parquet'
            data = pa.table({'event_time_utc': pa.array(
                [1_700_000_000_123_456_000], type=pa.timestamp('ns', tz='UTC'))})
            pq.write_table(data, canonical)
            original = canonical.read_bytes()
            with patch.object(config, 'M1_CANONICAL_PATH', canonical), \
                    patch.object(config, 'BOOTSTRAP_CANONICAL_PATH', output):
                self.assertEqual(prepare_input(), output)
            converted = pq.read_table(output)
            self.assertEqual(converted.schema.field('event_time_utc').type,
                             pa.timestamp('us', tz='UTC'))
            self.assertEqual(converted.to_pylist(), data.to_pylist())
            self.assertEqual(canonical.read_bytes(), original)

    def test_submicrosecond_timestamps_are_never_silently_truncated(self):
        with TemporaryDirectory() as folder:
            canonical = Path(folder) / 'canonical_activity.parquet'
            pq.write_table(pa.table({'event_time_utc': pa.array(
                [1_700_000_000_123_456_789], type=pa.timestamp('ns', tz='UTC'))}), canonical)
            with patch.object(config, 'M1_CANONICAL_PATH', canonical), \
                    patch.object(config, 'BOOTSTRAP_CANONICAL_PATH', Path(folder) / 'spark.parquet'):
                with self.assertRaises(pa.ArrowInvalid):
                    prepare_input()


if __name__ == '__main__':
    unittest.main()
