"""Paths, constants and closed enums shared by every stage.

Settings come from environment variables so the same code runs on a laptop and in the
Docker image. On a laptop, ``M1/.env`` (the same file Docker Compose reads) fills in any
variable that is not already set; inside the container, Compose sets them explicitly.
Without either, the defaults assume the repository layout:

    Datahawk_agents/
      kestrel-telemetry-pack-v1/   the unzipped data pack (git-ignored)
      M1/kestrel_clean/            this package
"""

from __future__ import annotations

import os
from pathlib import Path

M1_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = M1_DIR.parent


def _load_env_file(path: Path) -> None:
    """KEY=value lines from a .env file; variables already set in the environment win."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _path(variable: str, default: Path) -> Path:
    """A path setting; relative values are relative to M1/ (where .env lives)."""
    value = Path(os.environ.get(variable, default))
    return value if value.is_absolute() else (M1_DIR / value).resolve()


_load_env_file(M1_DIR / ".env")

DATA_DIR = _path("KESTREL_DATA_DIR", REPO_DIR / "kestrel-telemetry-pack-v1")
OUTPUT_DIR = _path("KESTREL_OUTPUT_DIR", M1_DIR / "output")
SILVER_DIR = OUTPUT_DIR / "silver"

# Inside Compose the pipeline gets DATABASE_URL with host "postgres", port 5432.
# On a laptop it is built from the same POSTGRES_* values Compose uses.
DATABASE_URL = os.environ.get("DATABASE_URL") or (
    "postgresql+psycopg://{user}:{password}@{host}:{port}/{db}".format(
        user=os.environ.get("POSTGRES_USER", "kestrel"),
        password=os.environ.get("POSTGRES_PASSWORD", "kestrel"),
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=os.environ.get("POSTGRES_PORT", "5433"),
        db=os.environ.get("POSTGRES_DB", "kestrel"),
    )
)

FILES = {
    "tenants": "tenants.csv",
    "agents": "agents.csv",
    "tools": "tools.csv",
    "model_pricing": "model_pricing.csv",
    "sandbox_policies": "sandbox_policies.json",
    "activity": "agent_activity.parquet",
    "network_flows": "network_flows.csv",
    "sandbox_audit": "sandbox_audit.log",
    "siem_alerts": "siem_alerts.json",
}

# --- Semantics fixed by the spec -------------------------------------------------------
LATE_THRESHOLD_S = 10  # late event: ingest_time - event_time > 10 s

# --- Conventions we established from the data (evidence in notebooks/01_profile.ipynb) ---
AUDIT_LOG_YEAR = 2026  # syslog lines carry no year; the pack covers 2026-01-31 .. 2026-03-31
AUDIT_LOG_UTC_OFFSET_H = 2  # every sandbox host writes fixed UTC+02:00, no DST

# SIEM <-> network-flow correlation window: the flow must start between
# SIEM_WINDOW_BEFORE_S before and SIEM_WINDOW_AFTER_S after the alert.
SIEM_WINDOW_BEFORE_S = 60
SIEM_WINDOW_AFTER_S = 5

# --- Closed enums ---------------------------------------------------------------------
# Rejection reasons in priority order: when several apply, the first one wins.
REJECT_REASONS = [
    "DUPLICATE_EVENT_ID",
    "UNKNOWN_AGENT_ID",
    "UNKNOWN_TENANT_ID",
    "MALFORMED_TIMESTAMP",
    "ORPHAN_EVENT",
    "INVALID_EVENT_TYPE",
    "MISSING_REQUIRED_FIELD",
    "INVALID_NUMERIC_RANGE",
    "LATE_BEYOND_WATERMARK",
    "UNPARSEABLE_RECORD",
    "SCHEMA_VIOLATION",
]

EVENT_TYPES = ["session.start", "llm.turn", "tool.call", "session.end", "session.error"]
TERMINAL_EVENT_TYPES = ["session.end", "session.error"]
LIFECYCLE_STATUSES = ["ok", "error"]  # lifecycle and llm.turn rows
TOOL_STATUSES = ["success", "failure", "denied", "timeout"]  # tool.call rows

TENANT_REGIONS = ["eu-west-1", "us-east-1", "me-south-1"]
FLOW_VERDICTS = ["allowed", "blocked", "logged_only"]
FLOW_PROTOCOLS = ["https", "http", "ssh", "smb", "dns", "rdp"]
AUDIT_DECISIONS = ["ALLOW", "DENY"]
AUDIT_ACTIONS = ["socket_connect", "file_read", "file_write", "process_spawn", "setuid", "mount", "ptrace"]
SIEM_SEVERITIES = ["low", "medium", "high", "critical"]
# injection_indicators is a pipe-separated list of these values ("" = none detected)
INJECTION_INDICATORS = ["instruction_override", "role_confusion", "exfil_request", "encoded_payload",
                        "tool_coercion", "policy_probe"]
