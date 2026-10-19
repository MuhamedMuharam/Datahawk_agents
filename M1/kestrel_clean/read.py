"""Phase 1: read every file in its own format into a bronze DataFrame.

Bronze means "exactly as it arrived": no value is parsed, repaired or dropped here.
CSV columns stay strings, Parquet keeps its own types, nested JSON is only flattened,
and syslog lines are split by a regex, with the lines that do not match kept aside.

Every bronze frame carries two provenance columns, so any record can later be traced
back to where it came from (the rejects table depends on this):

    source_file   the file name inside the pack
    source_line   CSV: physical line (header = 1, first record = 2)
                  Parquet: row position, from 1
                  JSON: position of the element in its array, from 1
                  syslog: physical line, from 1
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from . import config

# Column -> Arrow type, as the Dataset Description (section 3.5) promises.
EXPECTED_ACTIVITY_SCHEMA = {
    "event_id": "string", "event_time": "string", "ingest_time": "string",
    "sequence_number": "int64", "event_type": "string", "session_id": "string",
    "tenant_id": "string", "agent_id": "string", "release_version": "string",
    "sandbox_instance_id": "string", "status": "string", "latency_ms": "int64",
    "turn_index": "int64", "model_id": "string", "content_source": "string",
    "stated_goal": "string", "injection_indicators": "string", "input_tokens": "int64",
    "output_tokens": "int64", "finish_reason": "string", "tool_id": "string",
    "tool_version": "string", "finished_at": "string", "retry_number": "int64",
    "error_class": "string", "target_resource": "string", "bytes_out": "int64",
    "task_id": "string", "task_category": "string", "expected_tool_categories": "string",
}

# Mon DD HH:MM:SS host process[pid]: session=... instance=... decision=... action=... target=... reason=... policy_version=...
AUDIT_LINE = re.compile(
    r"^(?P<log_time>[A-Z][a-z]{2} [ \d]\d \d\d:\d\d:\d\d) "
    r"(?P<host>\S+) (?P<process>[\w-]+)\[(?P<pid>\d+)\]: "
    r"session=(?P<session_id>\S+) instance=(?P<sandbox_instance_id>\S+) "
    r"decision=(?P<decision>\S+) action=(?P<action>\S+) target=(?P<target>\S+) "
    r"reason=(?P<reason>\S+) policy_version=(?P<policy_version>\S+)$"
)


def _path(key: str, data_dir: Path | None = None) -> Path:
    return Path(data_dir or config.DATA_DIR) / config.FILES[key]


def _with_provenance(frame: pd.DataFrame, source_file: str, first_line: int) -> pd.DataFrame:
    frame = frame.reset_index(drop=True)
    frame.insert(0, "source_line", range(first_line, first_line + len(frame)))
    frame.insert(0, "source_file", source_file)
    return frame


# --- Parquet -----------------------------------------------------------------------------

def check_activity_schema(data_dir: Path | None = None) -> pd.DataFrame:
    """Compare the Parquet file's schema with the one the spec promises, column by column."""
    schema = pq.read_schema(_path("activity", data_dir))
    actual = {field.name: str(field.type) for field in schema}
    names = list(EXPECTED_ACTIVITY_SCHEMA) + [c for c in actual if c not in EXPECTED_ACTIVITY_SCHEMA]
    rows = [
        {"column": n, "expected": EXPECTED_ACTIVITY_SCHEMA.get(n), "actual": actual.get(n),
         "ok": EXPECTED_ACTIVITY_SCHEMA.get(n) == actual.get(n)}
        for n in names
    ]
    return pd.DataFrame(rows)


def read_activity(data_dir: Path | None = None) -> pd.DataFrame:
    """agent_activity.parquet. Counts stay nullable Int64, timestamps stay raw strings."""
    table = pq.read_table(_path("activity", data_dir))
    # int64 -> pandas' nullable Int64, otherwise a column with nulls silently becomes float
    frame = table.to_pandas(types_mapper={pa.int64(): pd.Int64Dtype()}.get)
    return _with_provenance(frame, config.FILES["activity"], first_line=1)


# --- CSV ---------------------------------------------------------------------------------

def read_csv(key: str, data_dir: Path | None = None) -> pd.DataFrame:
    """Any pack CSV, every column as text. Only an empty field counts as null (the pack's rule)."""
    frame = pd.read_csv(_path(key, data_dir), dtype=str, keep_default_na=False, na_values=[""])
    return _with_provenance(frame, config.FILES[key], first_line=2)


def read_tenants(data_dir: Path | None = None) -> pd.DataFrame:
    return read_csv("tenants", data_dir)


def read_agents(data_dir: Path | None = None) -> pd.DataFrame:
    return read_csv("agents", data_dir)


def read_tools(data_dir: Path | None = None) -> pd.DataFrame:
    return read_csv("tools", data_dir)


def read_model_pricing(data_dir: Path | None = None) -> pd.DataFrame:
    return read_csv("model_pricing", data_dir)


def read_network_flows(data_dir: Path | None = None) -> pd.DataFrame:
    return read_csv("network_flows", data_dir)


# --- Nested JSON ---------------------------------------------------------------------------

def read_policies(data_dir: Path | None = None) -> dict[str, pd.DataFrame]:
    """sandbox_policies.json, flattened into one header table and four child tables.

    policies        one row per (sandbox_profile_id, policy_version): scalar fields only,
                    plus has_network_block (a version without one allows no egress at all)
    policy_tools    one row per allowed tool
    policy_egress   one row per egress allowlist entry (may be a wildcard)
    policy_ports    one row per denied port
    policy_fs       one row per filesystem scope path (scope = read | write)
    """
    source = config.FILES["sandbox_policies"]
    with open(_path("sandbox_policies", data_dir), encoding="utf-8") as f:
        versions = json.load(f)

    header, tools, egress, ports, fs = [], [], [], [], []
    for position, policy in enumerate(versions, start=1):
        key = {"sandbox_profile_id": policy.get("sandbox_profile_id"), "policy_version": policy.get("policy_version")}
        network = policy.get("network")
        resources = policy.get("resources") or {}
        header.append({
            "source_file": source, "source_line": position, **key,
            "raw_policy": json.dumps(policy, ensure_ascii=False),
            "valid_from": policy.get("valid_from"), "valid_to": policy.get("valid_to"),
            "has_network_block": network is not None,
            "max_egress_mb": (network or {}).get("max_egress_mb"),
            "max_runtime_s": resources.get("max_runtime_s"),
            "max_memory_mb": resources.get("max_memory_mb"),
            "escalation_allowed": policy.get("escalation_allowed"),
        })
        child_key = {**key, "source_line": position}
        tools += [{**child_key, "tool_id": t} for t in policy.get("allowed_tools") or []]
        egress += [{**child_key, "egress_pattern": h} for h in (network or {}).get("egress_allowlist") or []]
        ports += [{**child_key, "denied_port": p} for p in (network or {}).get("denied_ports") or []]
        filesystem = policy.get("filesystem") or {}
        for scope in ("read", "write"):
            fs += [{**child_key, "scope": scope, "path": p} for p in filesystem.get(f"{scope}_scope") or []]

    return {
        "policies": pd.DataFrame(header),
        "policy_tools": pd.DataFrame(tools, columns=["sandbox_profile_id", "policy_version", "source_line", "tool_id"]),
        "policy_egress": pd.DataFrame(egress, columns=["sandbox_profile_id", "policy_version", "source_line", "egress_pattern"]),
        "policy_ports": pd.DataFrame(ports, columns=["sandbox_profile_id", "policy_version", "source_line", "denied_port"]),
        "policy_fs": pd.DataFrame(fs, columns=["sandbox_profile_id", "policy_version", "source_line", "scope", "path"]),
    }


def read_siem_alerts(data_dir: Path | None = None) -> tuple[pd.DataFrame, dict]:
    """siem_alerts.json: the alerts array flattened (destination.host -> destination_host), plus the envelope."""
    with open(_path("siem_alerts", data_dir), encoding="utf-8") as f:
        export = json.load(f)
    envelope = {k: v for k, v in export.items() if k != "alerts"}
    alerts = pd.json_normalize(export["alerts"])
    alerts.columns = alerts.columns.str.replace(".", "_", regex=False)
    return _with_provenance(alerts, config.FILES["siem_alerts"], first_line=1), envelope


# --- Syslog text -------------------------------------------------------------------------

def read_sandbox_audit(data_dir: Path | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """sandbox_audit.log, split by AUDIT_LINE.

    Returns (parsed, unparsed). parsed has one column per regex group, all text, plus
    raw_line; unparsed keeps every line the regex could not read, with its line number.
    """
    source = config.FILES["sandbox_audit"]
    parsed, unparsed = [], []
    with open(_path("sandbox_audit", data_dir), encoding="utf-8", errors="replace", newline="") as f:
        for number, line in enumerate(f, start=1):
            text = line.rstrip("\r\n")
            match = AUDIT_LINE.match(text)
            if match:
                parsed.append({"source_line": number, **match.groupdict(), "raw_line": text})
            else:
                unparsed.append({"source_line": number, "raw_line": text})
    parsed = pd.DataFrame(parsed)
    unparsed = pd.DataFrame(unparsed, columns=["source_line", "raw_line"])
    parsed.insert(0, "source_file", source)
    unparsed.insert(0, "source_file", source)
    return parsed, unparsed


# --- Everything ------------------------------------------------------------------------------

def load_all(data_dir: Path | None = None) -> dict[str, pd.DataFrame]:
    """Every batch file of M1 as bronze frames (stream_events and incident_labels are M2)."""
    audit, audit_unparsed = read_sandbox_audit(data_dir)
    siem, siem_envelope = read_siem_alerts(data_dir)
    return {
        "tenants": read_tenants(data_dir),
        "agents": read_agents(data_dir),
        "tools": read_tools(data_dir),
        "model_pricing": read_model_pricing(data_dir),
        **read_policies(data_dir),
        "activity": read_activity(data_dir),
        "network_flows": read_network_flows(data_dir),
        "sandbox_audit": audit,
        "sandbox_audit_unparsed": audit_unparsed,
        "siem_alerts": siem,
        "siem_envelope": pd.DataFrame([siem_envelope]),
    }


def row_counts(bronze: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """One row per bronze frame: how many rows and columns it has."""
    return pd.DataFrame(
        [{"frame": name, "rows": len(df), "columns": df.shape[1]} for name, df in bronze.items()]
    ).set_index("frame")


# --- Profiling ------------------------------------------------------------------------------

def profile(frame: pd.DataFrame) -> pd.DataFrame:
    """One row per column: dtype, Python types inside, nulls, distinct values, range, top values."""
    rows = {}
    for name, column in frame.items():
        values = column.dropna()
        hashable = not values.map(lambda v: isinstance(v, (list, dict))).any()
        orderable = pd.api.types.is_numeric_dtype(column) or pd.api.types.is_datetime64_any_dtype(column)
        rows[name] = {
            "dtype": str(column.dtype),
            "python types": ", ".join(sorted(values.map(lambda v: type(v).__name__).unique())),
            "missing": int(column.isna().sum()),
            "missing %": round(100 * column.isna().mean(), 2),
            "distinct": column.nunique() if hashable else None,
            "min": values.min() if orderable and len(values) else None,
            "max": values.max() if orderable and len(values) else None,
            "most common": column.value_counts().head(3).to_dict() if hashable else None,
        }
    return pd.DataFrame.from_dict(rows, orient="index")
