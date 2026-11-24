"""M2 settings shared by every phase: paths, database, Kafka, Spark, natural keys.

Values can be overridden by environment variables or M2/.env.
"""
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy.engine import URL

M2_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = M2_DIR.parent
load_dotenv(M2_DIR / ".env", override=False)

def _path(name: str, default: Path) -> Path:
    value = Path(os.environ.get(name, default))
    return value if value.is_absolute() else (M2_DIR / value).resolve()


DATA_DIR = _path("KESTREL_DATA_DIR", REPO_DIR / "kestrel-telemetry-pack-v1")
OUTPUT_DIR = _path("KESTREL_OUTPUT_DIR", M2_DIR / "output")
CANONICAL_PATH = OUTPUT_DIR / "canonical_activity.parquet"   # written by run_batch, read by Spark
PARQUET_ACTIVITY_DIR = OUTPUT_DIR / "parquet/activity"
QUARANTINE_DIR = OUTPUT_DIR / "quarantine"
CATALOG_DIR = OUTPUT_DIR / "catalog"
PARTITION_COLUMN = "event_date"

DATABASE_URL = os.environ.get("DATABASE_URL") or URL.create(
    "postgresql+psycopg",
    username=os.environ.get("POSTGRES_USER", "kestrel"),
    password=os.environ.get("POSTGRES_PASSWORD", "kestrel"),
    host=os.environ.get("POSTGRES_HOST", "localhost"),
    port=int(os.environ.get("POSTGRES_PORT", "5434")),
    database=os.environ.get("POSTGRES_DB", "kestrel_m2"),
).render_as_string(hide_password=False)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:9092")   # IPv4: the port is published on 127.0.0.1 only
RAW_TOPIC = os.environ.get("KAFKA_RAW_TOPIC", "kestrel.agent.events")
CURATED_TOPIC = os.environ.get("KAFKA_CURATED_TOPIC", "kestrel.agent.events.curated")
REJECTED_TOPIC = os.environ.get("KAFKA_REJECTED_TOPIC", "kestrel.agent.events.rejected")
TOPICS = (RAW_TOPIC, CURATED_TOPIC, REJECTED_TOPIC)
KAFKA_PARTITIONS = 3
KAFKA_KEY = "session_id"
CONSUMER_GROUP = os.environ.get("KAFKA_CONSUMER_GROUP", "datahawk-consumer")
STREAM_FILE = "stream_events.json"            # the live feed the producer replays
STREAM_RATE = float(os.environ.get("STREAM_RATE", "50"))   # messages per second; 0 = as fast as possible
WATERMARK_S = 60                              # Appendix B: 60 s lateness on event_time
SPARK_REMOTE = os.environ.get("SPARK_REMOTE", "sc://localhost:15002")
SPARK_KAFKA_BOOTSTRAP = os.environ.get("SPARK_KAFKA_BOOTSTRAP", "kafka:19092")   # Spark runs inside Docker
ANALYTICS_PREFIX = "analytics_"
# Task 5 results: the natural key of each analytics_* table (analytics/schema.sql).
ANALYTICS_KEYS = {
    "analytics_a01_daily_sessions_violations": ("date_key", "agent_id", "release_version"),
    "analytics_a02_duration_by_agent_type_hour": ("agent_type", "hour_band"),
    "analytics_a03_tokens_cost_turns": ("agent_id", "release_version", "tenant_id"),
    "analytics_a04_escalation_chain": ("session_id", "step"),
    "analytics_a05_quality_by_event_type": ("event_type",),
    "analytics_a06_top_agents_p95": ("agent_id",),
    "analytics_a07_tool_category_rates": ("category",),
    "analytics_a08_week_over_week_violations": ("agent_id", "release_version", "week_start"),
    "analytics_a09_attempts_before_terminal": ("session_id",),
    "analytics_a10_detection_by_tenant_agent_type": ("tenant_id", "agent_type"),
    "analytics_metrics": ("metric_no", "metric"),
}
SPARK_OUTPUT_DIR = os.environ.get("SPARK_OUTPUT_DIR", "/app/M2/output")   # output/ as the Spark server sees it
PERCENTILE_ACCURACY = 10000        # percentile_approx: relative error 1 / 10,000
A06_MIN_SESSIONS = 100             # a top-five agent needs at least this many terminal sessions
A08_MIN_TOOL_CALLS = 100           # a week enters the week-over-week ranking with at least this many calls
A09_TOP = 20                       # sessions kept in A9
ESCALATION_ACTIONS = ("setuid", "ptrace")   # escalation-class syscalls (metric 4, detection rule R1)
TOOL_FAILED = ("failure", "timeout")        # a tool attempt that ran and did not succeed
# Spark runs inside Docker, so it always reaches PostgreSQL by its Compose name, even from a notebook.
SPARK_JDBC_URL = os.environ.get(
    "SPARK_JDBC_URL", f"jdbc:postgresql://postgres:5432/{os.environ.get('POSTGRES_DB', 'kestrel_m2')}")
SPARK_JDBC_PROPERTIES = {
    "user": os.environ.get("POSTGRES_USER", "kestrel"),
    "password": os.environ.get("POSTGRES_PASSWORD", "kestrel"),
    "driver": "org.postgresql.Driver",
}

# Natural keys: the conflict target of every warehouse upsert (never M1's replace load).
TABLE_KEYS = {
    "dim_source_file": ("path", "sha256"),
    "dim_tenant": ("tenant_id",),
    "dim_agent": ("agent_id", "release_version"),
    "dim_tool": ("tool_id", "tool_version"),
    "dim_policy": ("sandbox_profile_id", "policy_version"),
    "dim_date": ("date_key",),
    "dim_time": ("time_key",),
    "fact_session": ("session_id",),
    "fact_prompt_turn": ("event_id",),
    "fact_tool_call": ("event_id",),
    "fact_network_flow": ("flow_id",),
    "fact_sandbox_decision": ("source_file_id", "source_line"),
    "fact_siem_alert": ("alert_id",),
    "fact_rejected_record": ("source_file_id", "source_line", "record_id"),
    "stream_activity": ("event_id",),            # Task 4: the curated stream, written by the consumer
    "agent_daily_behaviour": ("date_key", "agent_id", "release_version"),
    "tenant_risk_metrics": ("date_key", "tenant_id"),
    "policy_violation_metrics": ("date_key", "sandbox_profile_id", "policy_version"),
    "data_quality_metrics": ("date_key", "source_file_id", "event_type"),
}

POLICY_LIST_KEYS = {
    'policy_allowed_tool': ('sandbox_profile_id', 'policy_version', 'tool_id'),
    'policy_egress_host': ('sandbox_profile_id', 'policy_version', 'host'),
    'policy_denied_port': ('sandbox_profile_id', 'policy_version', 'port'),
}
WAREHOUSE_KEYS = {**TABLE_KEYS, **POLICY_LIST_KEYS}

# Resolve M2 settings before importing M1, whose config loads its own optional .env.
from kestrel_clean.integrate import CANONICAL_COLUMNS

CURATED_COLUMNS = (*CANONICAL_COLUMNS, "event_date")
