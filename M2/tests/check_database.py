"""Opt-in PostgreSQL integration check: all changes roll back."""
import unittest
import uuid
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.exc import DataError

from kestrel_m2 import config
from kestrel_m2.contracts.reasons import RejectReason


class DatabaseSetupTests(unittest.TestCase):
    def test_ddl_preserves_rows_and_declares_the_agreed_keys(self):
        engine = create_engine(config.DATABASE_URL)
        ddl_files = sorted((Path(config.M2_DIR) / 'kestrel_m2/warehouse/ddl').glob('*.sql'))
        try:
            with engine.connect() as conn:
                transaction = conn.begin()
                try:
                    for ddl in ddl_files:
                        conn.exec_driver_sql(ddl.read_text())
                    source_id = conn.execute(text("""
                        INSERT INTO dim_source_file
                            (path, sha256, format, size_bytes, row_count, ingested_at, run_id)
                        VALUES (:path, :hash, 'json', 1, 1, now(), 'phase0-test')
                        RETURNING source_file_id
                    """), {'path': f'phase0-test-{uuid.uuid4()}', 'hash': '0' * 64}).scalar_one()
                    conn.execute(text("""
                        INSERT INTO fact_rejected_record
                            (source_file_id, source_line, reason, raw_payload)
                        VALUES (:id, 1, 'SCHEMA_VIOLATION', '{}')
                    """), {'id': source_id})
                    for ddl in ddl_files:
                        conn.exec_driver_sql(ddl.read_text())
                    self.assertEqual(conn.execute(text(
                        'SELECT count(*) FROM fact_rejected_record WHERE source_file_id = :id'
                    ), {'id': source_id}).scalar_one(), 1)
                    enum = conn.execute(text("""
                        SELECT enumlabel FROM pg_enum
                        JOIN pg_type ON pg_type.oid = enumtypid
                        WHERE typname = 'reject_reason' ORDER BY enumsortorder
                    """)).scalars().all()
                    self.assertEqual(enum, [r.value for r in RejectReason])
                    for table, key in config.TABLE_KEYS.items():
                        constraints = conn.execute(text("""
                            SELECT array_agg(a.attname ORDER BY k.ordinality)
                            FROM pg_constraint c
                            CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(attnum, ordinality)
                            JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
                            WHERE c.conrelid = to_regclass(:table) AND c.contype IN ('p', 'u')
                            GROUP BY c.oid
                        """), {'table': table}).scalars().all()
                        self.assertIn(list(key), constraints, table)
                    with self.assertRaises(DataError):
                        with conn.begin_nested():
                            conn.execute(text("""
                                INSERT INTO fact_rejected_record
                                    (source_file_id, source_line, reason, raw_payload)
                                VALUES (:id, 2, 'UNKNOWN_REASON', '{}')
                            """), {'id': source_id})
                finally:
                    transaction.rollback()
        finally:
            engine.dispose()


if __name__ == '__main__':
    unittest.main()
