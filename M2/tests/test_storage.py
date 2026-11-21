"""Task 2 storage (warehouse/storage.py): the partitioned Parquet and the footer reader. Fast, small files only.

Run from the repository root:  PYTHONPATH=M1:M2 python -m unittest discover -s M2/tests
"""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from kestrel_m2.warehouse import storage


def small_canonical(folder):
    """Six events over three UTC days. 23:30 UTC on the 1st (01:30 on the 2nd in Cairo) stays on the 1st."""
    frame = pd.DataFrame({
        'activity_id': [f'ev_{i}' for i in range(6)],
        'event_time_utc': pd.to_datetime(['2026-03-01T23:30:00Z', '2026-03-01T08:00:00Z', '2026-03-02T00:00:00Z',
                                          '2026-03-02T12:00:00Z', '2026-03-03T23:59:59Z', '2026-03-03T01:00:00Z']),
        'tenant_id': ['tn_001', 'tn_002'] * 3,
        'activity_type': ['tool_call'] * 6,
        'is_policy_violation': [True, False] * 3,
    })
    path = Path(folder) / 'canonical.parquet'
    frame.to_parquet(path, index=False)
    return path


class PartitionTests(unittest.TestCase):
    def test_one_folder_per_utc_day_and_a_rerun_replaces_it(self):
        with TemporaryDirectory() as folder:
            source, target = small_canonical(folder), Path(folder) / 'activity'
            self.assertEqual(storage.write_partitioned(source, target), 3)
            (target / 'event_date=1999-01-01').mkdir()                      # left over from an old run
            self.assertEqual(storage.write_partitioned(source, target), 3)
            self.assertEqual(sorted(p.name for p in target.iterdir()),
                             ['event_date=2026-03-01', 'event_date=2026-03-02', 'event_date=2026-03-03'])
            con = storage.connect()
            rows = con.sql(f"SELECT event_date, count(*) FROM {storage.read_activity(target)} "
                           f"GROUP BY 1 ORDER BY 1").fetchall()
            self.assertEqual([n for _, n in rows], [2, 2, 2])
            one_day = f"SELECT count(*) FROM {storage.read_activity(target)} WHERE event_date = DATE '2026-03-02'"
            self.assertEqual(storage.files_scanned(one_day), (1, 3))           # the other days are skipped

    def test_footer_gives_each_row_group_its_first_and_last_day(self):
        with TemporaryDirectory() as folder:
            source, path = small_canonical(folder), Path(folder) / 'sorted.parquet'
            storage.connect().execute(f"COPY ({storage.curated_rows(source)}) TO '{path.as_posix()}' "
                                      f"(FORMAT parquet, ROW_GROUP_SIZE 2)")
            groups = storage.row_groups(path)
            self.assertEqual(groups['rows'].sum(), 6)
            self.assertEqual(groups.first_day.min(), '2026-03-01')
            self.assertEqual(groups.last_day.max(), '2026-03-03')


if __name__ == '__main__':
    unittest.main()
