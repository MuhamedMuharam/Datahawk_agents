"""M3 settings: M2's settings with M3's defaults, plus what orchestration adds.

Inside Docker every value comes from docker-compose.yml. On a laptop, M3/.env (optional) and the
defaults below point at M3's stack: PostgreSQL on 5435, Kafka on 9093, Spark Connect on 15003.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

M3_DIR = Path(__file__).resolve().parents[1]
load_dotenv(M3_DIR / '.env', override=False)

# M3's defaults, set before kestrel_m2.config reads the environment (variables already set win).
for name, value in {
    'POSTGRES_HOST': 'localhost',
    'POSTGRES_PORT': '5435',
    'POSTGRES_DB': 'kestrel',
    'POSTGRES_PASSWORD': 'datahawk-local',      # not "kestrel": Airflow masks the password wherever it appears in a log
    'KAFKA_BOOTSTRAP': '127.0.0.1:9093',
    'SPARK_REMOTE': 'sc://localhost:15003',
    'KESTREL_OUTPUT_DIR': str(M3_DIR / 'output' / 'pipeline'),
    'SPARK_OUTPUT_DIR': '/opt/kestrel/M3/output/pipeline',     # the same folder, as the Spark server sees it
}.items():
    os.environ.setdefault(name, value)

from kestrel_m2 import config as m2  # noqa: E402  (also puts M1 on the import path)

DATA_DIR = m2.DATA_DIR
OUTPUT_DIR = m2.OUTPUT_DIR                     # M2's outputs: silver/, canonical, parquet/, quarantine/, analytics/
HANDOFF_DIR = OUTPUT_DIR / 'handoff'           # what one task hands to the next, beside M2's own files
CHECKS_DIR = M3_DIR / 'output' / 'checks'      # one JSON report per DAG run (the snapshot, the checks)
DATABASE_URL = m2.DATABASE_URL

SQL_DIR = Path(__file__).with_name('pipeline') / 'sql'
OPS_SCHEMA = 'ops'                             # run metadata: one row per DAG run, not warehouse data
ROUND_DECIMALS = 6                             # analytics_* are compared at this precision (decision O9)
APPROX_TOLERANCE = 1e-3                        # percentile_approx values: relative difference allowed (O9)
