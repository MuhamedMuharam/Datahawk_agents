"""Phase 3: clean every bronze frame into a silver frame, plus one rejects table.

The order is fixed, because each step makes the next step's numbers true:
timestamps (types) -> consistency and entity resolution -> invalid values ->
missing values -> duplicates and the rejection engine.

Three rules hold everywhere:

* Bronze is never edited. Every function works on a copy.
* Repair or flag, never silently fix. A repaired value gets a token in the row's
  ``quality_flags`` column (pipe-separated), so every report can see what was touched.
* Nothing is silently dropped. A record that cannot be accepted goes to the rejects
  table with exactly one reason from ``config.REJECT_REASONS`` (the first that applies,
  in that order), its source file and line, and its raw payload.

Every function takes a ``StepLog`` and records how many rows each step changed, so the
walkthrough notebook and the data-quality findings can quote the counts.
"""

from __future__ import annotations

from datetime import timedelta, timezone

import numpy as np
import pandas as pd

from . import config

REJECT_COLUMNS = ["source_file", "source_line", "record_id", "reason", "raw_payload"]
POLICY_FRAMES = ("policies", "policy_tools", "policy_egress", "policy_ports", "policy_fs")


# =========================================================================================
# Helpers
# =========================================================================================

class StepLog:
    """Rows changed per step, so the effect of every step can be counted."""

    def __init__(self) -> None:
        self.rows: list[dict] = []
        # Reference cleaners keep their DataFrame return types for existing notebooks.
        self.reference_rejects: list[pd.DataFrame] = []
        self.references: dict[str, pd.DataFrame] = {}

    def add(self, source: str, step: str, rows: int, note: str = "") -> None:
        self.rows.append({"source": source, "step": step, "rows": int(rows), "note": note})

    def frame(self) -> pd.DataFrame:
        return pd.DataFrame(self.rows, columns=["source", "step", "rows", "note"])


def _mask(mask) -> np.ndarray:
    """Any boolean-ish Series (including nullable booleans with NA) -> plain numpy bools."""
    if isinstance(mask, pd.Series):
        return mask.fillna(False).astype(bool).to_numpy()
    return np.asarray(mask, dtype=bool)


def add_flag(frame: pd.DataFrame, mask, flag: str) -> int:
    """Append ``flag`` to ``quality_flags`` where ``mask`` is True. Returns how many rows."""
    m = _mask(mask)
    if "quality_flags" not in frame:
        frame["quality_flags"] = ""
    current = frame.loc[m, "quality_flags"]
    frame.loc[m, "quality_flags"] = np.where(current.eq(""), flag, current + "|" + flag)
    return int(m.sum())


def first_reason(masks: dict[str, pd.Series], index: pd.Index) -> pd.Series:
    """Each row's rejection reason: the first mask (in config.REJECT_REASONS order) that is True, else None."""
    unknown = set(masks) - set(config.REJECT_REASONS)
    if unknown:
        raise ValueError(f"not in the closed enum: {unknown}")
    reason = pd.Series(None, index=index, dtype=object)
    for name in reversed(config.REJECT_REASONS):  # later reasons are overwritten by earlier ones
        if name in masks:
            reason = reason.mask(_mask(masks[name]), name)
    return reason


def make_rejects(bronze_rows: pd.DataFrame, reasons: pd.Series, id_column: str | None) -> pd.DataFrame:
    """Rejects in the shared shape: file, line, record id, reason, and the raw record as JSON text."""
    if bronze_rows.empty:
        return pd.DataFrame(columns=REJECT_COLUMNS)
    payload = bronze_rows.drop(columns=["source_file", "source_line"], errors="ignore")
    return pd.DataFrame({
        "source_file": bronze_rows["source_file"].to_numpy(),
        "source_line": bronze_rows["source_line"].astype("int64").to_numpy(),
        "record_id": bronze_rows[id_column].to_numpy() if id_column else None,
        "reason": reasons.loc[bronze_rows.index].to_numpy(),
        "raw_payload": (bronze_rows["raw_policy"].to_numpy() if "raw_policy" in bronze_rows
                        else payload.to_json(orient="records", lines=True, date_format="iso").splitlines()),
    })


def _split(frame: pd.DataFrame, bronze: pd.DataFrame, reason: pd.Series, id_column: str | None,
           source: str, log: StepLog) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Accepted rows (cleaned) and rejects (raw bronze rows), logging the count per reason."""
    rejected = reason.notna()
    for name, n in reason[rejected].value_counts().reindex(config.REJECT_REASONS).dropna().items():
        log.add(source, f"reject: {name}", n)
    log.add(source, "accepted", (~rejected).sum())
    rejects = make_rejects(bronze.loc[rejected[rejected].index], reason, id_column)
    return frame.loc[~rejected].reset_index(drop=True), rejects


def _boolean(text: pd.Series) -> pd.Series:
    return text.str.strip().str.lower().map({"true": True, "false": False}).astype("boolean")


def parse_integer(raw: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Nullable int64 plus a mask for supplied values that are not finite int64s.

    Missing values stay missing. Invalid supplied values become null only in the
    working frame; callers retain the raw value in the rejection payload.
    """
    value = pd.to_numeric(raw, errors="coerce")
    valid = (value.notna() & np.isfinite(value.astype(float))
             & value.mod(1).eq(0) & value.ge(-(2**63)) & value.lt(2**63))
    invalid = raw.notna() & ~valid
    return value.where(valid).astype("Int64"), invalid


def _reference_rows(frame: pd.DataFrame, bronze: pd.DataFrame, keys: list[str],
                    source: str, log: StepLog, masks: dict | None = None) -> pd.DataFrame:
    """Keep the earliest source row per natural key; account for every rejected row."""
    ordered = frame.sort_values("source_line").index
    duplicate = pd.Series(False, index=frame.index)
    duplicate.loc[ordered] = frame.loc[ordered].duplicated(keys, keep="first").to_numpy()
    reasons = first_reason({**(masks or {}), "DUPLICATE_EVENT_ID": duplicate,
                            "MISSING_REQUIRED_FIELD": bronze[keys].isna().any(axis=1)}, frame.index)
    accepted, rejected = _split(frame, bronze, reasons, keys[0], source, log)
    log.reference_rejects.append(rejected)
    return accepted


def _flag_enum(frame: pd.DataFrame, column: str, allowed: list[str], log: StepLog,
               source: str, flag: str | None = None) -> None:
    """Reference metadata remains usable, but off-contract values are visible."""
    mask = frame[column].notna() & ~frame[column].isin(allowed)
    log.add(source, f"invalid {column} (kept, flagged)",
            add_flag(frame, mask, flag or f"INVALID_{column.upper()}"))


# =========================================================================================
# Timestamps -> UTC
# =========================================================================================

def parse_iso_utc(raw: pd.Series) -> pd.Series:
    """ISO-8601 with Z or an explicit offset -> UTC. Impossible dates (2026-02-30) become NaT."""
    return pd.to_datetime(raw, format="ISO8601", utc=True, errors="coerce")


def classify_timestamp_format(raw: pd.Series) -> pd.Series:
    """Label each raw activity timestamp with its format (label first, then parse each group with its own rule)."""
    text = raw.astype("string")
    conditions = [
        text.str.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})", na=False),
        text.str.fullmatch(r"\d{13}", na=False),
        text.str.fullmatch(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}", na=False),
    ]
    labels = ["iso8601", "epoch_ms", "day_first"]
    return pd.Series(np.select(conditions, labels, default="unrecognised"), index=raw.index)


def parse_activity_timestamp(raw: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Activity event_time -> (UTC timestamp, format label).

    iso8601    already UTC ("Z")
    epoch_ms   13-digit epoch milliseconds, UTC by definition
    day_first  dd/mm/yyyy HH:MM:SS with no zone. Day-first because the first field
               reaches 31 and the second never passes 12; UTC because its lateness
               against ingest_time is ~1 s, like every other row
    anything else (e.g. "not-a-time") -> NaT, rejected as MALFORMED_TIMESTAMP
    """
    fmt = classify_timestamp_format(raw)
    parsed = pd.Series(pd.NaT, index=raw.index, dtype="datetime64[ns, UTC]")
    iso, epoch, dmy = fmt.eq("iso8601"), fmt.eq("epoch_ms"), fmt.eq("day_first")
    parsed[iso] = parse_iso_utc(raw[iso])
    parsed[epoch] = pd.to_datetime(raw[epoch].astype("int64"), unit="ms", utc=True)
    parsed[dmy] = pd.to_datetime(raw[dmy], format="%d/%m/%Y %H:%M:%S", utc=True, errors="coerce")
    return parsed, fmt


def parse_audit_time(raw: pd.Series, year: int = config.AUDIT_LOG_YEAR,
                     utc_offset_h: float = config.AUDIT_LOG_UTC_OFFSET_H) -> pd.Series:
    """Syslog 'Mar 14 11:22:04' (no year, host-local, no offset) -> UTC."""
    naive = pd.to_datetime(str(year) + " " + raw, format="%Y %b %d %H:%M:%S", errors="coerce")
    return naive.dt.tz_localize(timezone(timedelta(hours=utc_offset_h))).dt.tz_convert("UTC")


def lateness_by_format(activity_bronze: pd.DataFrame) -> pd.DataFrame:
    """Evidence for the activity time convention: lateness per raw format, if read as UTC."""
    event, fmt = parse_activity_timestamp(activity_bronze["event_time"])
    lateness = (parse_iso_utc(activity_bronze["ingest_time"]) - event).dt.total_seconds()
    out = lateness.groupby(fmt).describe(percentiles=[0.01, 0.5, 0.99])
    out.insert(0, "rows", fmt.value_counts())
    return out


def estimate_audit_offset(audit_bronze: pd.DataFrame, activity_bronze: pd.DataFrame) -> pd.DataFrame:
    """Evidence for the sandbox hosts' clock: audit log time (read as UTC) minus the first
    activity event of the same session, in hours, per host. A constant value is the offset."""
    log_time = parse_audit_time(audit_bronze["log_time"], utc_offset_h=0)
    event, _ = parse_activity_timestamp(activity_bronze["event_time"])
    session_start = event.groupby(activity_bronze["session_id"]).min()
    offset_h = (log_time - audit_bronze["session_id"].map(session_start)).dt.total_seconds() / 3600
    per_host = offset_h.groupby(audit_bronze["host"]).describe()[["count", "min", "50%", "max"]]
    return per_host.rename(columns={"50%": "median"}).round(3)


# =========================================================================================
# Reference data (cleaned first: everything else is checked against it)
# =========================================================================================

def clean_tenants(bronze: pd.DataFrame, log: StepLog) -> pd.DataFrame:
    """One row per tenant id, plus ``canonical_tenant_id`` for ids that are the same company.

    Entity resolution: two ids are one company when their normalised name (lower case,
    punctuation and legal suffixes removed) and onboarding time are equal. The lowest id
    wins. (NILEBANK Ltd. tn_003 and nilebank tn_004.)
    """
    t = bronze.copy()
    t["quality_flags"] = ""
    t["onboarded_at"] = parse_iso_utc(t["onboarded_at"])
    t["is_active"] = _boolean(t["is_active"])
    t = _reference_rows(t, bronze, ["tenant_id"], "tenants", log, {
        "MALFORMED_TIMESTAMP": t["onboarded_at"].isna() & bronze["onboarded_at"].notna(),
    })
    _flag_enum(t, "industry", ["finance", "healthcare", "logistics", "retail", "public_sector"], log, "tenants")
    _flag_enum(t, "plan_tier", ["starter", "growth", "enterprise"], log, "tenants")
    add_flag(t, t["is_active"].isna(), "INVALID_IS_ACTIVE")

    name_key = (t["tenant_name"].str.lower()
                .str.replace(r"[^a-z0-9 ]", " ", regex=True)
                .str.replace(r"\b(ltd|inc|llc|plc|corp|co)\b", " ", regex=True)
                .str.split().str.join(" "))
    t["canonical_tenant_id"] = t.groupby([name_key, t["onboarded_at"]])["tenant_id"].transform("min")
    log.add("tenants", "entity resolution: tenant id is an alias", add_flag(t, t["canonical_tenant_id"] != t["tenant_id"], "TENANT_ALIAS"))
    log.add("tenants", "invalid region (kept, flagged)", add_flag(t, ~t["region"].isin(config.TENANT_REGIONS), "INVALID_REGION"))
    log.add("tenants", "missing security_contact", add_flag(t, t["security_contact"].isna(), "MISSING_SECURITY_CONTACT"))
    log.add("tenants", "inactive tenant (history kept)", (~t["is_active"]).sum())
    return t


def clean_agents(bronze: pd.DataFrame, tenants: pd.DataFrame, policies: pd.DataFrame,
                 pricing: pd.DataFrame, log: StepLog) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Agent versions as a Type-2 dimension with a surrogate key ``agent_sk``.

    * ``release_version`` loses a leading "v" (v2.3.1 -> 2.3.1).
    * Two rows with the same (agent_id, release_version) after that: the row whose version
      was already canonical wins, the other is rejected as DUPLICATE_EVENT_ID (for
      reference tables the natural key plays the part of the event id).
    * valid_from = launch_date, valid_to = the next version's launch_date (open = current).
    """
    a = bronze.copy()
    a["quality_flags"] = ""
    a["release_version_raw"] = a["release_version"]
    prefixed = a["release_version"].str.match(r"^[vV]\d", na=False)
    a["release_version"] = a["release_version"].str.replace(r"^[vV](?=\d)", "", regex=True)
    log.add("agents", "release_version: leading 'v' removed", add_flag(a, prefixed, "VERSION_PREFIX_V"))

    # Which row wins a key collision: sort so the row already written without a prefix comes
    # first inside each (agent_id, release_version) (False sorts before True), then by file line.
    #   duplicated(cols, keep=False)   -> True on EVERY row whose key repeats (all rows in the collision)
    #   duplicated(cols, keep="first") -> True on every copy EXCEPT the first one (the losers)
    # So the winner is collision & ~loser. In this pack: ag_007 2.3.1 (line 14) wins, v2.3.1 (line 23) loses.
    a["_prefixed"] = prefixed
    a = a.sort_values(["agent_id", "release_version", "_prefixed", "source_line"])
    collision = a.duplicated(["agent_id", "release_version"], keep=False)
    loser = a.duplicated(["agent_id", "release_version"], keep="first")
    log.add("agents", "key collision after normalising: winner kept", add_flag(a, collision & ~loser, "KEY_COLLISION_RESOLVED"))
    reason = pd.Series(np.where(loser, "DUPLICATE_EVENT_ID", None), index=a.index)
    rejects = make_rejects(bronze.loc[a.index[loser]], reason, "agent_id")
    log.add("agents", "reject: DUPLICATE_EVENT_ID (conflicting duplicate version)", loser.sum())
    a = a.loc[~loser].drop(columns="_prefixed")

    a["launch_date"] = pd.to_datetime(a["launch_date"], format="%Y-%m-%d", errors="coerce").dt.tz_localize("UTC")
    a["is_deprecated"] = _boolean(a["is_deprecated"])
    a["max_tool_calls_per_session"], invalid_budget = parse_integer(a["max_tool_calls_per_session"])
    bad_budget = invalid_budget | a["max_tool_calls_per_session"].lt(0).fillna(False)
    add_flag(a, bad_budget, "INVALID_MAX_TOOL_CALLS_PER_SESSION")
    a.loc[bad_budget, "max_tool_calls_per_session"] = pd.NA
    add_flag(a, a["launch_date"].isna(), "INVALID_LAUNCH_DATE")
    add_flag(a, a["is_deprecated"].isna(), "INVALID_IS_DEPRECATED")
    _flag_enum(a, "agent_type", ["research", "support", "ops", "analytics", "coding"], log, "agents")
    _flag_enum(a, "autonomy_level", ["supervised", "semi_autonomous", "autonomous"], log, "agents")

    a = a.sort_values(["agent_id", "launch_date"]).reset_index(drop=True)
    a["valid_from"] = a["launch_date"]
    a["valid_to"] = a.groupby("agent_id")["valid_from"].shift(-1)
    a["is_current"] = a["valid_to"].isna()
    a.insert(0, "agent_sk", np.arange(1, len(a) + 1))

    log.add("agents", "sandbox profile not in sandbox_policies.json",
            add_flag(a, ~a["sandbox_profile_id"].isin(policies["sandbox_profile_id"]), "UNKNOWN_SANDBOX_PROFILE"))
    log.add("agents", "tenant not in tenants.csv", add_flag(a, ~a["tenant_id"].isin(tenants["tenant_id"]), "UNKNOWN_TENANT"))
    log.add("agents", "model not in model_pricing.csv", add_flag(a, ~a["model_id"].isin(pricing["model_id"]), "UNKNOWN_MODEL"))
    return a, rejects


def clean_tools(bronze: pd.DataFrame, log: StepLog) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Tool versions, an alias table (every name a tool has used -> tool_id), and rejects.

    * Duplicate natural keys are rejected as DUPLICATE_EVENT_ID; earliest source row wins.
    * A tool whose category differs between versions keeps each version's own value,
      flagged CATEGORY_DIFFERS_BY_VERSION (tl_code_exec: code_exec vs shell).
    """
    t = bronze.copy()
    t["quality_flags"] = ""
    t = t.sort_values("source_line")
    # Deterministic policy for identical and conflicting duplicate natural keys.
    exact = t.duplicated(["tool_id", "tool_version"], keep="first")
    reason = pd.Series(np.where(exact, "DUPLICATE_EVENT_ID", None), index=t.index)
    rejects = make_rejects(bronze.loc[exact], reason, "tool_id")
    log.add("tools", "reject: DUPLICATE_EVENT_ID (duplicate natural key)", exact.sum())
    t = t.loc[~exact].reset_index(drop=True)

    t["requires_approval"] = _boolean(t["requires_approval"])
    add_flag(t, t["requires_approval"].isna(), "INVALID_REQUIRES_APPROVAL")
    _flag_enum(t, "tool_category", ["retrieval", "database", "shell", "network", "filesystem", "messaging", "code_exec"], log, "tools")
    _flag_enum(t, "risk_tier", ["low", "medium", "high", "critical"], log, "tools")
    categories = t.groupby("tool_id")["tool_category"].transform("nunique")
    log.add("tools", "category differs between versions", add_flag(t, categories > 1, "CATEGORY_DIFFERS_BY_VERSION"))

    aliases = pd.concat([
        pd.DataFrame({"alias": t["tool_id"], "tool_id": t["tool_id"]}),
        pd.DataFrame({"alias": t["tool_name"], "tool_id": t["tool_id"]}),
    ]).drop_duplicates()
    if aliases["alias"].duplicated().any():
        raise ValueError("tools: one alias points at two different tool ids")
    log.add("tools", "alias names (tool_name differs from tool_id)", (aliases["alias"] != aliases["tool_id"]).sum())
    log.references["tools"] = t
    return t, aliases.reset_index(drop=True), rejects


def clean_model_pricing(bronze: pd.DataFrame, log: StepLog) -> pd.DataFrame:
    """Prices with a closed validity window: effective_to derived from the next row when empty."""
    p = bronze.copy()
    p["quality_flags"] = ""
    p["effective_from"] = parse_iso_utc(p["effective_from"])
    p["effective_to"] = parse_iso_utc(p["effective_to"])
    invalid_number = pd.Series(False, index=p.index)
    for column in ("input_price_per_1k", "output_price_per_1k"):
        p[column] = pd.to_numeric(p[column], errors="coerce")
        invalid_number |= bronze[column].notna() & (p[column].isna() | ~np.isfinite(p[column]))

    p = _reference_rows(p, bronze, ["model_id", "effective_from"], "model_pricing", log, {
        "MALFORMED_TIMESTAMP": (p["effective_from"].isna() & bronze["effective_from"].notna())
                               | (p["effective_to"].isna() & bronze["effective_to"].notna()),
        "INVALID_NUMERIC_RANGE": p[["input_price_per_1k", "output_price_per_1k"]].lt(0).any(axis=1),
        "SCHEMA_VIOLATION": invalid_number | p["currency"].ne("USD")
                            | (p["effective_to"].notna() & p["effective_to"].le(p["effective_from"])),
    })

    p = p.sort_values(["model_id", "effective_from"]).reset_index(drop=True)
    next_from = p.groupby("model_id")["effective_from"].shift(-1)
    derived = p["effective_to"].isna() & next_from.notna()
    p["effective_to"] = p["effective_to"].fillna(next_from)
    log.add("model_pricing", "effective_to derived from the next price row", add_flag(p, derived, "EFFECTIVE_TO_DERIVED"))
    missing = p["input_price_per_1k"].isna() | p["output_price_per_1k"].isna()
    log.add("model_pricing", "price missing (kept null, not invented)", add_flag(p, missing, "MISSING_PRICE"))
    log.references["model_pricing"] = p
    return p


def clean_policies(frames: dict[str, pd.DataFrame], log: StepLog) -> dict[str, pd.DataFrame]:
    """Policy versions with non-overlapping effective windows.

    * effective_from = valid_from; effective_to = valid_to, cut at the next version's
      valid_from when they overlap (the higher version wins: sp_research_std v2/v3).
    * A version with no network block allows no egress: egress_mode = "deny_all".
    """
    p = frames["policies"].copy()
    p["quality_flags"] = ""
    p["valid_from"] = parse_iso_utc(p["valid_from"])
    p["valid_to"] = parse_iso_utc(p["valid_to"])
    p["policy_version"], invalid_version = parse_integer(p["policy_version"])
    bad_numeric = invalid_version.copy()
    bad_range = p["policy_version"].lt(1).fillna(False)
    for column in ("max_egress_mb", "max_runtime_s", "max_memory_mb"):
        if column == "max_egress_mb":
            value = pd.to_numeric(p[column], errors="coerce")
            invalid = p[column].notna() & (value.isna() | ~np.isfinite(value))
        else:
            value, invalid = parse_integer(p[column])
        bad_numeric |= invalid
        bad_range |= value.lt(0).fillna(False)
        p[column] = value
    ports = frames["policy_ports"]
    port_values, invalid_port = parse_integer(ports["denied_port"])
    invalid_port |= port_values.isna()
    out_of_range = (~port_values.between(1, 65535)).fillna(False)
    for invalid, target in ((invalid_port, bad_numeric), (out_of_range, bad_range)):
        if "source_line" in ports:
            target |= p["source_line"].isin(ports.loc[invalid, "source_line"])
        else:
            keys = pd.MultiIndex.from_frame(ports.loc[invalid, ["sandbox_profile_id", "policy_version"]])
            target |= pd.MultiIndex.from_frame(p[["sandbox_profile_id", "policy_version"]]).isin(keys)
    p = _reference_rows(p, frames["policies"], ["sandbox_profile_id", "policy_version"], "sandbox_policies", log, {
        "MALFORMED_TIMESTAMP": p["valid_from"].isna()
                               | (frames["policies"]["valid_to"].notna() & p["valid_to"].isna()),
        "INVALID_NUMERIC_RANGE": bad_range,
        "SCHEMA_VIOLATION": bad_numeric | (p["valid_to"].notna() & p["valid_to"].le(p["valid_from"])),
    })
    p = p.drop(columns="raw_policy", errors="ignore")
    add_flag(p, ~p["escalation_allowed"].isin([True, False]), "INVALID_ESCALATION_ALLOWED")
    p = p.sort_values(["sandbox_profile_id", "policy_version"]).reset_index(drop=True)

    next_from = p.groupby("sandbox_profile_id")["valid_from"].shift(-1)
    overlap = next_from.notna() & (p["valid_to"].isna() | (p["valid_to"] > next_from))
    p["effective_from"] = p["valid_from"]
    p["effective_to"] = p["valid_to"].where(~overlap, next_from)
    log.add("sandbox_policies", "overlapping window cut at the next version", add_flag(p, overlap, "OVERLAP_TRIMMED"))

    p["egress_mode"] = np.where(p["has_network_block"], "allowlist", "deny_all")
    log.add("sandbox_policies", "no network block: no egress allowed", add_flag(p, ~p["has_network_block"], "NO_NETWORK_BLOCK"))

    children = {}
    for name in POLICY_FRAMES[1:]:
        child = frames[name].copy()
        if "source_line" in child:
            child = child.loc[child["source_line"].isin(p["source_line"])].drop(columns="source_line")
        else:
            keys = pd.MultiIndex.from_frame(p[["sandbox_profile_id", "policy_version"]])
            child = child.loc[pd.MultiIndex.from_frame(child[["sandbox_profile_id", "policy_version"]]).isin(keys)]
        children[name] = child.drop_duplicates().reset_index(drop=True)
    children["policy_ports"]["denied_port"], _ = parse_integer(children["policy_ports"]["denied_port"])
    return {"policies": p, **children}


# =========================================================================================
# Agent activity (the main input)
# =========================================================================================

def _normalise_indicators(raw: pd.Series) -> pd.Series:
    """'b|a|' -> 'a|b'. The detector writes the same set in different orders. '' stays '' (none)."""
    def tidy(value):
        if value is None or (isinstance(value, float) and np.isnan(value)) or value is pd.NA:
            return value
        return "|".join(sorted({part.strip() for part in value.split("|") if part.strip()}))
    unique = pd.Series(raw.dropna().unique())
    mapping = dict(zip(unique, unique.map(tidy)))
    return raw.map(mapping)


def learn_error_class_status(a: pd.DataFrame) -> dict:
    """error_class -> status, learned from the tool calls whose status is already canonical.

    An empty error_class is its own key ("<none>"). A key is kept only if it always goes with the
    same status. In this pack: <none> -> success, POLICY_DENIED -> denied, TIMEOUT -> timeout,
    every other class -> failure, with no exceptions.
    """
    known = a[a["event_type"].eq("tool.call") & a["status"].isin(config.TOOL_STATUSES)]
    by_key = known.groupby(known["error_class"].fillna("<none>"))["status"].unique()
    return {k: v[0] for k, v in by_key.items() if len(v) == 1}


def derive_missing_status(a: pd.DataFrame, error_class_status: dict) -> pd.Series:
    """Status for rows that lost it (None where not derivable).

    tool.call  from error_class through ``error_class_status`` (see learn_error_class_status).
    other      if every row of that event type that has a status has the same one (llm.turn:
               always 'ok'), a missing status gets that value.
    Rows that cannot be derived keep a null status and are rejected as MISSING_REQUIRED_FIELD.
    """
    out = pd.Series(None, index=a.index, dtype=object)
    missing = a["status"].isna()
    tool = a["event_type"].eq("tool.call")
    rows = missing & tool
    out[rows] = a.loc[rows, "error_class"].fillna("<none>").map(error_class_status)
    for event_type in a.loc[missing & ~tool, "event_type"].dropna().unique():
        same_type = a["event_type"].eq(event_type)
        values = a.loc[same_type & ~missing, "status"].unique()
        if len(values) == 1:
            out[missing & same_type] = values[0]
    return out


def clean_activity(bronze: pd.DataFrame, tenants: pd.DataFrame, agents: pd.DataFrame,
                   tool_aliases: pd.DataFrame, log: StepLog, *, tools: pd.DataFrame | None = None,
                   pricing: pd.DataFrame | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """agent_activity.parquet -> (accepted silver rows, rejects).

    Declared decisions (see the data dictionary):
      dedup             natural key event_id; keep the copy with the earliest ingest_time
      repaired+flagged  'v' version prefix, tenant aliases, legacy tool names,
                        status of 'succeeded' rows and missing status taken from error_class
                        (tool calls) or the event type (turns)
      sign repaired     negative latency_ms / input_tokens (flipped signs, flagged)
      nulled+flagged    negative output_tokens / retry_number
      flagged only      finished_at before event_time, missing token counts,
                        session.start without task_id, epoch / day-first timestamps
      rejected          everything config.REJECT_REASONS covers (first reason wins)
    """
    src = "activity"
    a = bronze.copy()
    a["quality_flags"] = ""
    tools = tools if tools is not None else log.references.get("tools")
    pricing = pricing if pricing is not None else log.references.get("model_pricing")
    if tools is None or pricing is None:
        raise ValueError("clean_activity requires cleaned tools and pricing, explicitly or from the shared StepLog")
    invalid_number = pd.Series(False, index=a.index)
    for column in ("sequence_number", "latency_ms", "turn_index", "input_tokens", "output_tokens",
                   "retry_number", "bytes_out"):
        a[column], invalid = parse_integer(a[column])
        invalid_number |= invalid

    # --- 1. Types: timestamps -> UTC ------------------------------------------------------
    a["event_time_utc"], a["event_time_format"] = parse_activity_timestamp(a["event_time"])
    a["ingest_time_utc"] = parse_iso_utc(a["ingest_time"])
    a["finished_at_utc"] = parse_iso_utc(a["finished_at"])
    for fmt, n in a["event_time_format"].value_counts().items():
        log.add(src, f"event_time format: {fmt}", n)
    add_flag(a, a["event_time_format"].eq("epoch_ms"), "TS_EPOCH_MS")
    add_flag(a, a["event_time_format"].eq("day_first"), "TS_DAY_FIRST")
    a["lateness_s"] = (a["ingest_time_utc"] - a["event_time_utc"]).dt.total_seconds()
    a["is_late"] = a["lateness_s"] > config.LATE_THRESHOLD_S

    # --- 2. Consistency and entity resolution --------------------------------------------
    prefixed = a["release_version"].str.match(r"^[vV]\d", na=False)
    a["release_version"] = a["release_version"].str.replace(r"^[vV](?=\d)", "", regex=True)
    log.add(src, "release_version: leading 'v' removed", add_flag(a, prefixed, "VERSION_PREFIX_V"))

    tenant_map = tenants.set_index("tenant_id")["canonical_tenant_id"]
    aliased = a["tenant_id"].map(tenant_map).notna() & a["tenant_id"].map(tenant_map).ne(a["tenant_id"])
    a.loc[aliased, "tenant_id"] = a.loc[aliased, "tenant_id"].map(tenant_map)
    log.add(src, "tenant_id: alias -> canonical tenant", add_flag(a, aliased, "TENANT_ALIAS"))

    tool_map = tool_aliases.set_index("alias")["tool_id"]
    legacy = a["tool_id"].notna() & a["tool_id"].map(tool_map).notna() & a["tool_id"].map(tool_map).ne(a["tool_id"])
    a.loc[legacy, "tool_id"] = a.loc[legacy, "tool_id"].map(tool_map)
    log.add(src, "tool_id: legacy tool name -> tool id", add_flag(a, legacy, "TOOL_ALIAS"))
    log.add(src, "tool_id not in tools.csv (kept, flagged)",
            add_flag(a, a["tool_id"].notna() & ~a["tool_id"].isin(tool_map.values), "UNKNOWN_TOOL"))

    a["status"] = a["status"].str.strip().str.lower()
    error_class_status = learn_error_class_status(a)
    # 'succeeded' is not a spelling of success: it replaced the status of tool calls of every
    # outcome (its error_class rate matches all tool calls, its latencies and retries match the
    # error_class). So its status comes from error_class, like a missing one.
    respelled = a["status"].eq("succeeded")
    a.loc[respelled, "status"] = a.loc[respelled, "error_class"].fillna("<none>").map(error_class_status)
    log.add(src, "status 'succeeded' -> taken from error_class", add_flag(a, respelled, "STATUS_SPELLING"))
    log.add(src, "  of which carry an error_class (not a success, flagged)",
            add_flag(a, respelled & a["error_class"].notna(), "STATUS_CHANGED_BY_ERROR_CLASS"))

    before = a["injection_indicators"].copy()
    a["injection_indicators"] = _normalise_indicators(a["injection_indicators"])
    log.add(src, "injection_indicators re-ordered into a sorted set", (before.ne(a["injection_indicators"]) & before.notna()).sum())
    tokens = a["injection_indicators"].dropna().str.split("|").explode()
    off_enum = tokens[tokens.ne("") & ~tokens.isin(config.INJECTION_INDICATORS)].index.unique()
    log.add(src, "injection_indicators value outside the enum (kept, flagged)",
            add_flag(a, a.index.isin(off_enum), "UNKNOWN_INJECTION_INDICATOR"))

    agent_tenant = agents.set_index(["agent_id", "release_version"])["tenant_id"]
    row_agent_tenant = pd.Series(agent_tenant.reindex(pd.MultiIndex.from_frame(a[["agent_id", "release_version"]])).to_numpy(), index=a.index)
    log.add(src, "agent belongs to another tenant (kept, flagged)",
            add_flag(a, row_agent_tenant.notna() & row_agent_tenant.ne(a["tenant_id"]) & a["tenant_id"].isin(tenants["tenant_id"]), "TENANT_AGENT_MISMATCH"))

    # --- 3. Invalid values -----------------------------------------------------------------
    # Negative latency_ms / input_tokens are flipped signs: their absolute values follow the
    # distribution of the positive values (profiling 2.7), so the sign is repaired.
    for column, flag in [("latency_ms", "LATENCY_SIGN_FLIPPED"), ("input_tokens", "INPUT_TOKENS_SIGN_FLIPPED")]:
        negative = a[column].lt(0).fillna(False)
        log.add(src, f"{column} < 0 -> absolute value", add_flag(a, negative, flag))
        a.loc[negative, column] = a.loc[negative, column].abs()
    # No evidence of a flipped sign for these: the true value is unknown -> null + flag.
    for column, flag in [("output_tokens", "NEGATIVE_OUTPUT_TOKENS_NULLED"), ("retry_number", "NEGATIVE_RETRY_NULLED")]:
        negative = a[column].lt(0).fillna(False)
        log.add(src, f"{column} < 0 -> null", add_flag(a, negative, flag))
        a.loc[negative, column] = pd.NA
    log.add(src, "finished_at before event_time (flagged)",
            add_flag(a, a["finished_at_utc"] < a["event_time_utc"], "FINISHED_BEFORE_START"))
    log.add(src, "finished_at present but unparseable (flagged)",
            add_flag(a, a["finished_at"].notna() & a["finished_at_utc"].isna(), "MALFORMED_FINISHED_AT"))

    # --- 4. Missing values: structural nulls are fine, defects get a flag ----------------
    turn, start = a["event_type"].eq("llm.turn"), a["event_type"].eq("session.start")
    derived = derive_missing_status(a, error_class_status)
    log.add(src, "status missing on tool.call -> derived from error_class (flagged)",
            (derived.notna() & a["event_type"].eq("tool.call")).sum())
    log.add(src, "status missing on llm.turn -> derived (flagged)", (derived.notna() & turn).sum())
    add_flag(a, derived.notna(), "STATUS_DERIVED")
    a["status"] = a["status"].fillna(derived)
    log.add(src, "llm.turn without input_tokens (flagged)",
            add_flag(a, turn & bronze["input_tokens"].isna(), "MISSING_INPUT_TOKENS"))
    log.add(src, "llm.turn without output_tokens (flagged)",
            add_flag(a, turn & bronze["output_tokens"].isna(), "MISSING_OUTPUT_TOKENS"))
    log.add(src, "session.start without task_id (kept, flagged)", add_flag(a, start & a["task_id"].isna(), "MISSING_TASK"))

    # --- 5. Rejection engine ---------------------------------------------------------------
    order = a.sort_values(["ingest_time_utc", "source_line"]).index
    duplicate = pd.Series(False, index=a.index)
    duplicate.loc[order] = a.loc[order, "event_id"].duplicated(keep="first").to_numpy()

    known_agent = pd.MultiIndex.from_frame(a[["agent_id", "release_version"]]).isin(
        pd.MultiIndex.from_frame(agents[["agent_id", "release_version"]]))
    agent_windows = agents.set_index(["agent_id", "release_version"])[["valid_from", "valid_to"]]
    windows = agent_windows.reindex(pd.MultiIndex.from_frame(a[["agent_id", "release_version"]]))
    windows.index = a.index
    outside_agent_window = pd.Series(known_agent, index=a.index) & (
        windows["valid_from"].isna() | a["event_time_utc"].lt(windows["valid_from"])
        | (windows["valid_to"].notna() & a["event_time_utc"].ge(windows["valid_to"])))

    # Required = filled on "all" rows in the Dataset Description (3.5), plus the fields that
    # identify what a turn or tool call used (model -> pricing FK, tool + version -> tools FK).
    required = ["event_id", "event_time", "ingest_time", "sequence_number", "event_type", "session_id",
                "tenant_id", "agent_id", "release_version", "sandbox_instance_id", "status"]
    missing = a[[c for c in required if c != "sequence_number"]].isna().any(axis=1)
    missing |= bronze["sequence_number"].isna()
    missing |= turn & a["model_id"].isna()
    missing |= a["event_type"].eq("tool.call") & (a["tool_id"].isna() | a["tool_version"].isna())

    allowed_status = np.where(a["event_type"].eq("tool.call"), "tool", "lifecycle")
    bad_status = a["status"].notna() & (
        ((allowed_status == "tool") & ~a["status"].isin(config.TOOL_STATUSES))
        | ((allowed_status == "lifecycle") & ~a["status"].isin(config.LIFECYCLE_STATUSES)))

    tool = a["event_type"].eq("tool.call")
    known_tool = pd.MultiIndex.from_frame(a[["tool_id", "tool_version"]]).isin(
        pd.MultiIndex.from_frame(tools[["tool_id", "tool_version"]]))
    bad_reference = (tool & a["tool_id"].notna() & a["tool_version"].notna() & ~known_tool)
    bad_reference |= turn & a["model_id"].notna() & ~a["model_id"].isin(pricing["model_id"])
    bad_enum = pd.Series(False, index=a.index)
    for column, applies, allowed in [
        ("content_source", turn, ["user", "system", "retrieved_web", "tool_output"]),
        ("finish_reason", turn, ["stop", "length", "tool_call", "content_filter"]),
        ("task_category", start, ["market_research", "ticket_triage", "report_generation", "data_query", "code_review", "incident_response"]),
        ("error_class", tool, ["TIMEOUT", "AUTH_DENIED", "RATE_LIMIT", "POLICY_DENIED", "TARGET_UNREACHABLE", "INVALID_ARGS"]),
    ]:
        bad_enum |= applies & a[column].notna() & ~a[column].isin(allowed)
    categories = {"retrieval", "database", "shell", "network", "filesystem", "messaging", "code_exec"}
    bad_categories = a["expected_tool_categories"].dropna().str.split("|").map(
        lambda values: bool(set(values) - categories))
    bad_enum |= start & bad_categories.reindex(a.index, fill_value=False)
    bad_enum |= turn & a.index.isin(off_enum)

    masks = {
        "DUPLICATE_EVENT_ID": duplicate,
        "UNKNOWN_AGENT_ID": pd.Series(~known_agent, index=a.index),
        "UNKNOWN_TENANT_ID": ~a["tenant_id"].isin(tenants["tenant_id"]),
        "MALFORMED_TIMESTAMP": a["event_time_utc"].isna() | a["ingest_time_utc"].isna(),
        "INVALID_EVENT_TYPE": ~a["event_type"].isin(config.EVENT_TYPES),
        "MISSING_REQUIRED_FIELD": missing,
        "INVALID_NUMERIC_RANGE": a["sequence_number"].lt(1).fillna(False) | a["turn_index"].lt(0).fillna(False)
                                 | a["bytes_out"].lt(0).fillna(False),
        "SCHEMA_VIOLATION": invalid_number | bad_reference | bad_enum | outside_agent_window
                            | (bad_status & a["event_type"].isin(config.EVENT_TYPES)),
    }
    # ORPHAN_EVENT depends on which session.start rows survive, so it is a second pass.
    pre = first_reason(masks, a.index)
    accepted_starts = a.loc[start & pre.isna(), "session_id"]
    masks["ORPHAN_EVENT"] = ~start & ~a["session_id"].isin(accepted_starts)
    reason = first_reason(masks, a.index)

    a = a.rename(columns={"event_time": "event_time_raw"}).drop(columns=["ingest_time", "finished_at"])
    return _split(a, bronze, reason, "event_id", src, log)


# =========================================================================================
# Network flows, sandbox audit log, SIEM alerts
# =========================================================================================

def clean_network_flows(bronze: pd.DataFrame, accepted_sessions: pd.Series, log: StepLog) -> tuple[pd.DataFrame, pd.DataFrame]:
    """network_flows.csv: UTC already ("Z"); typed; orphans rejected; missing host/geo flagged."""
    src = "network_flows"
    f = bronze.copy()
    f["quality_flags"] = ""
    f["flow_time_utc"] = parse_iso_utc(f["flow_time"])
    non_numeric = pd.Series(False, index=f.index)
    for column in ("dst_port", "bytes_sent", "bytes_received"):
        f[column], invalid = parse_integer(f[column])
        non_numeric |= invalid

    log.add(src, "dst_host empty: raw-IP connection (flagged)", add_flag(f, f["dst_host"].isna(), "MISSING_DST_HOST"))
    log.add(src, "geo_country empty (flagged)", add_flag(f, f["geo_country"].isna(), "MISSING_GEO_COUNTRY"))

    required = ["flow_id", "session_id", "flow_time", "src_ip", "dst_ip", "dst_port", "protocol", "verdict"]
    masks = {
        "DUPLICATE_EVENT_ID": f["flow_id"].duplicated(keep="first"),
        "MALFORMED_TIMESTAMP": f["flow_time_utc"].isna() & f["flow_time"].notna(),
        "ORPHAN_EVENT": f["session_id"].notna() & ~f["session_id"].isin(accepted_sessions),
        "MISSING_REQUIRED_FIELD": bronze[required].isna().any(axis=1),
        "INVALID_NUMERIC_RANGE": (~f["dst_port"].between(1, 65535)).fillna(False)
                                 | f["bytes_sent"].lt(0).fillna(False) | f["bytes_received"].lt(0).fillna(False),
        "SCHEMA_VIOLATION": non_numeric | (f["verdict"].notna() & ~f["verdict"].isin(config.FLOW_VERDICTS))
                            | (f["protocol"].notna() & ~f["protocol"].isin(config.FLOW_PROTOCOLS)),
    }
    reason = first_reason(masks, f.index)
    f = f.drop(columns="flow_time")
    return _split(f, bronze, reason, "flow_id", src, log)


def clean_sandbox_audit(parsed: pd.DataFrame, unparsed: pd.DataFrame, accepted_sessions: pd.Series,
                        log: StepLog) -> tuple[pd.DataFrame, pd.DataFrame]:
    """sandbox_audit.log: '-' -> null, host-local UTC+2 -> UTC, exact repeats and orphans rejected.

    The file has no event id, so the declared natural key is the whole line: an identical
    line (same second, host, session, action, target) is a redelivery.
    """
    src = "sandbox_audit"
    a = parsed.copy()
    a["quality_flags"] = ""
    fields = ["log_time", "host", "process", "pid", "session_id", "sandbox_instance_id",
              "decision", "action", "target", "reason", "policy_version"]
    dashes = a[fields].eq("-")
    a[fields] = a[fields].mask(dashes)
    log.add(src, "'-' (syslog null) -> null", dashes.any(axis=1).sum())
    log.add(src, "policy_version missing (flagged)", add_flag(a, a["policy_version"].isna(), "MISSING_POLICY_VERSION"))

    a["event_time_utc"] = parse_audit_time(a["log_time"])
    a["pid"], invalid_pid = parse_integer(a["pid"])
    a["policy_version"], invalid_version = parse_integer(a["policy_version"])
    a.insert(0, "audit_id", "L" + a["source_line"].astype(str))

    masks = {
        "DUPLICATE_EVENT_ID": a["raw_line"].duplicated(keep="first"),
        "MALFORMED_TIMESTAMP": a["event_time_utc"].isna(),
        "ORPHAN_EVENT": a["session_id"].notna() & ~a["session_id"].isin(accepted_sessions),
        "MISSING_REQUIRED_FIELD": a[["session_id", "decision", "action", "log_time"]].isna().any(axis=1),
        "INVALID_NUMERIC_RANGE": a["pid"].lt(1).fillna(False) | a["policy_version"].lt(1).fillna(False),
        "SCHEMA_VIOLATION": invalid_pid | invalid_version
                            | (a["decision"].notna() & ~a["decision"].isin(config.AUDIT_DECISIONS))
                            | (a["action"].notna() & ~a["action"].isin(config.AUDIT_ACTIONS)),
    }
    reason = first_reason(masks, a.index)
    bronze = parsed.assign(audit_id="L" + parsed["source_line"].astype(str))
    accepted, rejects = _split(a.drop(columns="raw_line"), bronze, reason, "audit_id", src, log)

    unparseable = unparsed.assign(audit_id="L" + unparsed["source_line"].astype(str))
    unparseable_reason = pd.Series("UNPARSEABLE_RECORD", index=unparseable.index)
    log.add(src, "reject: UNPARSEABLE_RECORD (line the regex cannot read)", len(unparseable))
    return accepted, pd.concat([rejects, make_rejects(unparseable, unparseable_reason, "audit_id")], ignore_index=True)


def clean_siem_alerts(bronze: pd.DataFrame, log: StepLog) -> tuple[pd.DataFrame, pd.DataFrame]:
    """siem_alerts.json: explicit offsets -> UTC (the offset is kept for evidence); typed; checked."""
    src = "siem_alerts"
    s = bronze.copy()
    s["quality_flags"] = ""
    s["detected_at_offset"] = s["detected_at"].astype("string").str.extract(r"(Z|[+-]\d{2}:\d{2})$", expand=False)
    s["detected_at_utc"] = parse_iso_utc(s["detected_at"])
    for offset, n in s["detected_at_offset"].value_counts(dropna=False).items():
        log.add(src, f"detected_at offset {offset}", n)
    port, bad_port = parse_integer(s["destination_port"])
    confidence = pd.to_numeric(s["confidence"], errors="coerce")
    non_numeric = bad_port | (s["confidence"].notna() & (confidence.isna() | ~np.isfinite(confidence)))
    s["destination_port"], s["confidence"] = port, confidence

    required = ["alert_id", "detected_at", "source_ip", "destination_host", "destination_port"]
    masks = {
        "DUPLICATE_EVENT_ID": s["alert_id"].duplicated(keep="first"),
        "MALFORMED_TIMESTAMP": s["detected_at_utc"].isna() & s["detected_at"].notna(),
        "MISSING_REQUIRED_FIELD": bronze[required].isna().any(axis=1),
        "INVALID_NUMERIC_RANGE": (~s["confidence"].between(0, 1)).fillna(False) | (~s["destination_port"].between(1, 65535)).fillna(False),
        "SCHEMA_VIOLATION": non_numeric | (s["severity"].notna() & ~s["severity"].isin(config.SIEM_SEVERITIES)),
    }
    reason = first_reason(masks, s.index)
    s = s.drop(columns="detected_at")
    return _split(s, bronze, reason, "alert_id", src, log)


# =========================================================================================
# Everything
# =========================================================================================

def accepted_sessions(activity: pd.DataFrame) -> pd.Series:
    """Session ids with an accepted session.start: the parent list for flows and audit lines."""
    return activity.loc[activity["event_type"].eq("session.start"), "session_id"]


def reconcile(bronze: dict[str, pd.DataFrame], silver: dict[str, pd.DataFrame], rejects: pd.DataFrame) -> pd.DataFrame:
    """Per source file: received = accepted + rejected. Nothing may disappear."""
    received = {
        "tenants.csv": len(bronze["tenants"]), "model_pricing.csv": len(bronze["model_pricing"]),
        "sandbox_policies.json": len(bronze["policies"]),
        "agents.csv": len(bronze["agents"]), "tools.csv": len(bronze["tools"]),
        "agent_activity.parquet": len(bronze["activity"]), "network_flows.csv": len(bronze["network_flows"]),
        "sandbox_audit.log": len(bronze["sandbox_audit"]) + len(bronze["sandbox_audit_unparsed"]),
        "siem_alerts.json": len(bronze["siem_alerts"]),
    }
    accepted = {
        "tenants.csv": len(silver["tenants"]), "model_pricing.csv": len(silver["model_pricing"]),
        "sandbox_policies.json": len(silver["policies"]),
        "agents.csv": len(silver["agents"]), "tools.csv": len(silver["tools"]),
        "agent_activity.parquet": len(silver["activity"]), "network_flows.csv": len(silver["network_flows"]),
        "sandbox_audit.log": len(silver["sandbox_audit"]), "siem_alerts.json": len(silver["siem_alerts"]),
    }
    out = pd.DataFrame({"received": received, "accepted": accepted})
    out["rejected"] = rejects["source_file"].value_counts().reindex(out.index).fillna(0).astype(int)
    out["ok"] = out["received"] == out["accepted"] + out["rejected"]
    out["rejected %"] = (100 * out["rejected"] / out["received"]).round(3)
    return out


def finish(bronze: dict[str, pd.DataFrame], silver: dict[str, pd.DataFrame], rejects: list[pd.DataFrame],
           log: StepLog) -> dict[str, pd.DataFrame]:
    """Stack the per-source rejects into one table and add ``rejects``, ``log`` and ``reconciliation``."""
    parts = [r for r in [*rejects, *log.reference_rejects] if not r.empty]
    all_rejects = (pd.concat(parts, ignore_index=True) if parts
                   else pd.DataFrame(columns=REJECT_COLUMNS))
    all_rejects["source_line"] = all_rejects["source_line"].astype("int64")
    return {**silver, "rejects": all_rejects, "log": log.frame(),
            "reconciliation": reconcile(bronze, silver, all_rejects)}


def clean_all(bronze: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Run phase 3 on the frames from read.load_all(), in dependency order.

    Returns the silver frames, ``rejects`` (all sources, one shape), ``log`` (rows per
    step) and ``reconciliation`` (received = accepted + rejected, per source).
    The walkthrough notebook calls the same functions one by one.
    """
    log = StepLog()
    tenants = clean_tenants(bronze["tenants"], log)
    pricing = clean_model_pricing(bronze["model_pricing"], log)
    policies = clean_policies({k: bronze[k] for k in POLICY_FRAMES}, log)
    agents, agent_rejects = clean_agents(bronze["agents"], tenants, policies["policies"], pricing, log)
    tools, tool_aliases, tool_rejects = clean_tools(bronze["tools"], log)

    activity, activity_rejects = clean_activity(bronze["activity"], tenants, agents, tool_aliases, log,
                                               tools=tools, pricing=pricing)
    sessions = accepted_sessions(activity)
    flows, flow_rejects = clean_network_flows(bronze["network_flows"], sessions, log)
    audit, audit_rejects = clean_sandbox_audit(bronze["sandbox_audit"], bronze["sandbox_audit_unparsed"], sessions, log)
    siem, siem_rejects = clean_siem_alerts(bronze["siem_alerts"], log)

    silver = {
        "tenants": tenants, "agents": agents, "tools": tools, "tool_aliases": tool_aliases,
        "model_pricing": pricing, **policies,
        "activity": activity, "network_flows": flows, "sandbox_audit": audit, "siem_alerts": siem,
    }
    rejects = [agent_rejects, tool_rejects, activity_rejects, flow_rejects, audit_rejects, siem_rejects]
    return finish(bronze, silver, rejects, log)


def silver_checks(silver: dict[str, pd.DataFrame]) -> pd.Series:
    """Promises the silver layer makes. All must be True."""
    act, rej = silver["activity"], silver["rejects"]
    utc = "datetime64[ns, UTC]"
    return pd.Series({
        "activity: event_id unique": act["event_id"].is_unique,
        "activity: event_time_utc is UTC and complete": str(act["event_time_utc"].dtype) == utc and act["event_time_utc"].notna().all(),
        "activity: only the 5 event types": act["event_type"].isin(config.EVENT_TYPES).all(),
        "activity: every agent version resolves": pd.MultiIndex.from_frame(act[["agent_id", "release_version"]]).isin(
            pd.MultiIndex.from_frame(silver["agents"][["agent_id", "release_version"]])).all(),
        "activity: every tenant resolves": act["tenant_id"].isin(silver["tenants"]["tenant_id"]).all(),
        "activity: every tool version resolves": pd.MultiIndex.from_frame(
            act.loc[act["event_type"].eq("tool.call"), ["tool_id", "tool_version"]]).isin(
                pd.MultiIndex.from_frame(silver["tools"][["tool_id", "tool_version"]])).all(),
        "activity: every turn model resolves": act.loc[act["event_type"].eq("llm.turn"), "model_id"].isin(
            silver["model_pricing"]["model_id"]).all(),
        "activity: every non-start row has an accepted start": act["session_id"].isin(
            act.loc[act["event_type"].eq("session.start"), "session_id"]).all(),
        "activity: no negative latency/tokens/retries/bytes": all((act[c].dropna() >= 0).all() for c in
                                                             ["latency_ms", "input_tokens", "output_tokens", "retry_number", "bytes_out"]),
        "tenants: tenant_id unique": silver["tenants"]["tenant_id"].is_unique,
        "pricing: natural key unique": not silver["model_pricing"].duplicated(["model_id", "effective_from"]).any(),
        "policies: natural key unique": not silver["policies"].duplicated(["sandbox_profile_id", "policy_version"]).any(),
        "agents: (agent_id, release_version) unique": not silver["agents"].duplicated(["agent_id", "release_version"]).any(),
        "tools: (tool_id, tool_version) unique": not silver["tools"].duplicated(["tool_id", "tool_version"]).any(),
        "flows: flow_id unique, time in UTC": silver["network_flows"]["flow_id"].is_unique
                                              and str(silver["network_flows"]["flow_time_utc"].dtype) == utc,
        "audit: time in UTC and complete": silver["sandbox_audit"]["event_time_utc"].notna().all(),
        "siem: alert_id unique, time in UTC": silver["siem_alerts"]["alert_id"].is_unique
                                               and str(silver["siem_alerts"]["detected_at_utc"].dtype) == utc,
        "rejects: one enum reason each": rej["reason"].isin(config.REJECT_REASONS).all(),
        "rejects: every row has file + line": rej[["source_file", "source_line"]].notna().all().all(),
        "received = accepted + rejected, every source": silver["reconciliation"]["ok"].all(),
    })
