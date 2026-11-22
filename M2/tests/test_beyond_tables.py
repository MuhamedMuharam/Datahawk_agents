"""Task 3: policies flattened in DuckDB, and the source-file catalogue. Fast, no database needed.

Run from M2/, with the environment active:  python -m unittest discover -s tests
"""
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

import kestrel_m2  # noqa: F401  first: it adds M1 (home of kestrel_clean) to the import path
from kestrel_clean import read
from kestrel_m2 import config
from kestrel_m2.beyond_tables.catalog import catalogue_files, source_catalogue
from kestrel_m2.beyond_tables.policies import flatten_policies

KEY = ['sandbox_profile_id', 'policy_version']


def rows(frame, columns):
    """The rows as a sorted list of tuples, so two frames compare regardless of order and dtypes."""
    return sorted(frame[columns].astype(object).where(frame[columns].notna(), None).itertuples(index=False, name=None))


class PolicyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.duck = flatten_policies(config.DATA_DIR)
        cls.m1 = read.read_policies(config.DATA_DIR)          # M1's flattening, in pandas

    def test_one_row_per_policy_version(self):
        versions = self.duck['policy_versions']
        self.assertEqual(len(versions), 10)
        self.assertFalse(versions.duplicated(KEY).any())
        no_network = versions.set_index(KEY).loc[('sp_ops_elevated', 4)]
        self.assertFalse(no_network.has_network_block)               # no network block: no egress at all

    def test_lists_match_m1_row_for_row(self):
        for duck, m1, m1_column, column in [('policy_allowed_tool', 'policy_tools', 'tool_id', 'tool_id'),
                                            ('policy_egress_host', 'policy_egress', 'egress_pattern', 'host'),
                                            ('policy_denied_port', 'policy_ports', 'denied_port', 'port')]:
            ours = self.duck[duck]
            theirs = self.m1[m1].rename(columns={m1_column: column}).astype({'policy_version': 'int64', column: ours[column].dtype})
            self.assertEqual(rows(ours, KEY + [column]), rows(theirs, KEY + [column]), duck)

    def test_versions_match_m1(self):
        ours = self.duck['policy_versions']
        theirs = self.m1['policies'].astype({'policy_version': 'int64'})
        for column in ['max_runtime_s', 'max_memory_mb', 'escalation_allowed']:
            self.assertEqual(rows(ours, KEY + [column]), rows(theirs.astype({column: ours[column].dtype}), KEY + [column]), column)
        self.assertEqual(sorted(ours.valid_from), sorted(pd.to_datetime(theirs.valid_from, utc=True)))


class CatalogueTests(unittest.TestCase):
    def test_hashes_are_stable_rows_are_records_and_copies_are_flagged(self):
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

    def test_the_pack_has_eleven_files(self):
        catalogue = source_catalogue(config.DATA_DIR)
        self.assertEqual(len(catalogue), 11)
        self.assertFalse(catalogue.is_duplicate.any())


if __name__ == '__main__':
    unittest.main()
