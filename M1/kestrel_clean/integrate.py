"""Phase 4: integrate the silver frames into one canonical activity table.

Maps the six activity types into canonical columns, joins effective policies,
correlates SIEM alerts, computes risk indicators and costs, and assembles the table.

Decisions implemented here (write them into docs/data_dictionary.md):
  * agent_sk / sandbox profile: resolved from the row's own (agent_id, release_version).
  * Policy version: the version whose [effective_from, effective_to) holds event_time_utc.
    Overlaps were already resolved in clean_policies. Audit rows keep the log's own
    policy_version and fall back to the window join only where the log has none.
  * is_policy_violation is only evaluated for tool calls and network flows. It is <NA> on
    every other row, and <NA> where the agent has no policy (NO_POLICY_PROFILE).
  * cost_usd only on prompt turns, null when a token count or a price is null (NO_PRICE).
  * ingest_time_utc / lateness_s exist only for activity rows; null for flows, audit, SIEM.
  * SIEM correlation: flow within [alert - SIEM_BEFORE_S, alert + SIEM_AFTER_S] on
    (src_ip, dst_ip, dst_port); exactly one flow = matched, several = ambiguous (nearest
    attached, all candidates kept), none = unmatched; cloud-ids alerts are their own category.
"""

from __future__ import annotations

import fnmatch

import numpy as np
import pandas as pd

try:
    from . import config as _cfg
except ImportError:  # imported outside the package
    _cfg = None

SIEM_BEFORE_S = getattr(_cfg, "SIEM_WINDOW_BEFORE_S", 60)
SIEM_AFTER_S = getattr(_cfg, "SIEM_WINDOW_AFTER_S", 5)

ACTIVITY_TYPES = [
    "lifecycle",
    "prompt_turn",
    "tool_call",
    "network_flow",
    "sandbox_decision",
    "siem_alert",
]

CANONICAL_COLUMNS = [
    "activity_id",
    "source_file",
    "source_format",
    "event_time_utc",
    "ingest_time_utc",
    "lateness_s",
    "tenant_id",
    "agent_sk",
    "session_id",
    "task_id",
    "activity_type",
    "activity_subtype",
    "status",
    "verdict",
    "target_resource",
    "policy_version_applied",
    "is_policy_violation",
    "risk_indicators",
    "tokens_in",
    "tokens_out",
    "cost_usd",
    "quality_flags",
]

LIFECYCLE_EVENTS = ["session.start", "session.end", "session.error"]
_TIME_COLS = ["event_time_utc", "ingest_time_utc"]
_INT_COLS = ["agent_sk", "policy_version_applied", "tokens_in", "tokens_out"]
_FLOAT_COLS = ["lateness_s", "cost_usd"]
_BOOL_COLS = ["is_policy_violation"]
_PIPE_COLS = ["risk_indicators", "quality_flags"]
_POLICY_KEYS = ("sandbox_profile_id", "policy_version", "source_file", "source_line")


# --------------------------------------------------------------------------- helpers


def _ns(s: pd.Series) -> pd.Series:
    """Timestamps as tz-aware UTC at nanosecond resolution (merge_asof needs identical dtypes)."""
    return pd.to_datetime(s, utc=True).astype("datetime64[ns, UTC]")


def _col(df: pd.DataFrame, name: str, default=pd.NA) -> pd.Series:
    if name in df.columns:
        return df[name]
    return pd.Series(default, index=df.index, dtype="object")


def _first_col(df: pd.DataFrame, candidates: list[str], what: str) -> str:
    for c in candidates:
        if c in df.columns:
            return c
    raise KeyError(f"no column for {what}: tried {candidates}, have {list(df.columns)}")


def _value_col(df: pd.DataFrame, preferred: tuple[str, ...] = ()) -> str:
    """The single payload column of a flattened policy child table (profile, version, <value>)."""
    for c in preferred:
        if c in df.columns:
            return c
    rest = [c for c in df.columns if c not in _POLICY_KEYS]
    if len(rest) != 1:
        raise KeyError(f"cannot tell the value column of {list(df.columns)}")
    return rest[0]


def _add_flag(flags: pd.Series, mask, flag: str) -> pd.Series:
    """Append `flag` to the pipe-separated quality_flags of the rows where mask is True."""
    flags = flags.fillna("").astype(object)
    cur = flags.to_numpy(dtype=object)
    new = np.where(cur == "", flag, cur + "|" + flag)
    return pd.Series(np.where(np.asarray(mask, dtype=bool), new, cur), index=flags.index, dtype=object)


def _as_pipe(s: pd.Series) -> pd.Series:
    """Indicator sets/lists/strings -> pipe-separated string; none -> ''."""

    def f(v):
        if isinstance(v, (set, frozenset, list, tuple, np.ndarray)):
            return "|".join(sorted(str(x) for x in v))
        if v is None or pd.isna(v):
            return ""
        return str(v)

    return s.map(f).astype(object)


def _union(*parts: pd.Series) -> pd.Series:
    """Row-wise union of pipe-separated strings (empty string = nothing)."""
    out = np.asarray(parts[0].fillna(""), dtype=object)
    for p in parts[1:]:
        b = np.asarray(pd.Series(p, index=parts[0].index).fillna(""), dtype=object)
        out = np.where(out == "", b, np.where(b == "", out, out + "|" + b))
    return pd.Series(out, index=parts[0].index, dtype=object)


def _shape(df: pd.DataFrame) -> pd.DataFrame:
    """Force exactly CANONICAL_COLUMNS with a fixed dtype per column, so frames concat cleanly."""
    n = len(df)
    out = {}
    for c in CANONICAL_COLUMNS:
        present = c in df.columns
        s = df[c] if present else None
        if c in _TIME_COLS:
            out[c] = _ns(s) if present else pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns, UTC]")
        elif c in _INT_COLS:
            out[c] = pd.to_numeric(s, errors="coerce").astype("Int64") if present else pd.array([pd.NA] * n, dtype="Int64")
        elif c in _FLOAT_COLS:
            out[c] = pd.to_numeric(s, errors="coerce").astype("float64") if present else np.full(n, np.nan)
        elif c in _BOOL_COLS:
            out[c] = s.astype("boolean") if present else pd.array([pd.NA] * n, dtype="boolean")
        elif c in _PIPE_COLS:
            out[c] = s.fillna("").astype(object) if present else np.full(n, "", dtype=object)
        else:
            out[c] = s.astype("object") if present else np.full(n, None, dtype=object)
    return pd.DataFrame(out, index=df.index)


# --------------------------------------------------------------------------- policy join


def _effective_version(profile: pd.Series, when: pd.Series, policies: pd.DataFrame) -> pd.Series:
    """policy_version whose [effective_from, effective_to) contains `when`, per sandbox profile.

    Returns a nullable Int64 Series aligned with `profile.index` (<NA> = no profile or no window).
    """
    n = len(profile)
    left = pd.DataFrame(
        {
            "_row": np.arange(n),
            "sandbox_profile_id": profile.astype("object").reset_index(drop=True),
            "t": _ns(when).reset_index(drop=True),
        }
    )
    left = left[left["t"].notna() & left["sandbox_profile_id"].notna()].sort_values("t")

    pol = policies[["sandbox_profile_id", "policy_version", "effective_from", "effective_to"]].copy()
    pol["sandbox_profile_id"] = pol["sandbox_profile_id"].astype("object")
    pol["effective_from"] = _ns(pol["effective_from"])
    pol["effective_to"] = _ns(pol["effective_to"])
    pol["policy_version"] = pd.to_numeric(pol["policy_version"]).astype("float64")
    pol = pol.sort_values("effective_from")

    m = pd.merge_asof(
        left, pol, left_on="t", right_on="effective_from", by="sandbox_profile_id", direction="backward"
    )
    ok = m["effective_to"].isna() | (m["t"] < m["effective_to"])
    version = np.full(n, np.nan)
    version[m["_row"].to_numpy()] = m["policy_version"].where(ok).to_numpy(dtype=float)
    return pd.Series(version, index=profile.index).astype("Int64")


def effective_policy(activity: pd.DataFrame, agents: pd.DataFrame, policies: pd.DataFrame) -> pd.Series:
    """policy_version_applied for each activity row, aligned with activity.index."""
    if "sandbox_profile_id" in activity.columns:
        profile = activity["sandbox_profile_id"]
    else:
        tmp = activity[["agent_id", "release_version"]].merge(
            agents[["agent_id", "release_version", "sandbox_profile_id"]].drop_duplicates(
                ["agent_id", "release_version"]
            ),
            on=["agent_id", "release_version"],
            how="left",
        )
        profile = pd.Series(tmp["sandbox_profile_id"].to_numpy(dtype=object), index=activity.index)
    return _effective_version(profile, activity["event_time_utc"], policies)


def tool_violations(activity: pd.DataFrame, policy_tools: pd.DataFrame) -> pd.Series:
    """True where a tool call uses a tool outside the effective allowlist.

    Needs activity_type, sandbox_profile_id, policy_version_applied, tool_id.
    <NA> for non-tool rows and for rows with no policy.
    """
    out = pd.Series(pd.NA, index=activity.index, dtype="boolean")
    m = (activity["activity_type"] == "tool_call") & activity["policy_version_applied"].notna()
    if not m.any():
        return out
    allowed = set(
        zip(
            policy_tools["sandbox_profile_id"],
            pd.to_numeric(policy_tools["policy_version"]).astype(int),
            policy_tools["tool_id"],
        )
    )
    sub = activity.loc[m]
    keys = zip(
        sub["sandbox_profile_id"],
        pd.to_numeric(sub["policy_version_applied"]).astype(int),
        sub["tool_id"],
    )
    out.loc[m] = [k not in allowed for k in keys]
    return out


def egress_violations(
    flows: pd.DataFrame,
    policies: pd.DataFrame,
    policy_egress: pd.DataFrame,
    policy_ports: pd.DataFrame,
) -> pd.Series:
    """True where a flow breaks the effective egress policy.

    Violation = version denies all egress, or dst_port is denied, or dst_host matches no
    allowlist entry (fnmatch, so '*.public-data.example' works; a raw IP with no dst_host
    matches nothing). Needs sandbox_profile_id and policy_version_applied on `flows`.
    <NA> where there is no effective policy.
    """
    out = pd.Series(pd.NA, index=flows.index, dtype="boolean")

    mode = {
        (p, int(v)): e
        for p, v, e in zip(policies["sandbox_profile_id"], policies["policy_version"], policies["egress_mode"])
    }
    ecol = _value_col(policy_egress, ("egress_host", "host", "pattern", "host_pattern"))
    pcol = _value_col(policy_ports, ("denied_port", "port"))
    patterns: dict[tuple, list[str]] = {}
    for p, v, h in zip(policy_egress["sandbox_profile_id"], policy_egress["policy_version"], policy_egress[ecol]):
        patterns.setdefault((p, int(v)), []).append(str(h).lower())
    denied: dict[tuple, set[int]] = {}
    for p, v, port in zip(policy_ports["sandbox_profile_id"], policy_ports["policy_version"], policy_ports[pcol]):
        denied.setdefault((p, int(v)), set()).add(int(port))

    m = flows["policy_version_applied"].notna()
    if not m.any():
        return out
    sub = flows.loc[m]
    ports = pd.to_numeric(sub["dst_port"], errors="coerce")
    result = []
    for prof, ver, host, port in zip(
        sub["sandbox_profile_id"], sub["policy_version_applied"], sub["dst_host"], ports
    ):
        key = (prof, int(ver))
        if mode.get(key) == "deny_all":
            result.append(True)
        elif pd.notna(port) and int(port) in denied.get(key, ()):
            result.append(True)
        elif not isinstance(host, str) or not host:
            result.append(True)
        else:
            h = host.lower()
            result.append(not any(fnmatch.fnmatchcase(h, pat) for pat in patterns.get(key, ())))
    out.loc[m] = result
    return out


# --------------------------------------------------------------------------- cost


def turn_cost(turns: pd.DataFrame, pricing: pd.DataFrame) -> pd.Series:
    """USD cost per prompt turn at the price effective at turn time (6 decimals).

    Null where a token count is null, the price is null (mdl_kst_nano_1) or no price window
    contains the turn. Aligned with turns.index.
    """
    n = len(turns)
    left = pd.DataFrame(
        {
            "_row": np.arange(n),
            "model_id": turns["model_id"].astype("object").reset_index(drop=True),
            "t": _ns(turns["event_time_utc"]).reset_index(drop=True),
            "tin": pd.to_numeric(turns["input_tokens"], errors="coerce").astype("float64").reset_index(drop=True),
            "tout": pd.to_numeric(turns["output_tokens"], errors="coerce").astype("float64").reset_index(drop=True),
        }
    )
    left = left[left["model_id"].notna() & left["t"].notna()].sort_values("t")

    pr = pricing[
        ["model_id", "effective_from", "effective_to", "input_price_per_1k", "output_price_per_1k"]
    ].copy()
    pr["model_id"] = pr["model_id"].astype("object")
    pr["effective_from"] = _ns(pr["effective_from"])
    pr["effective_to"] = _ns(pr["effective_to"])
    for c in ("input_price_per_1k", "output_price_per_1k"):
        pr[c] = pd.to_numeric(pr[c], errors="coerce").astype("float64")
    pr = pr.sort_values("effective_from")

    m = pd.merge_asof(left, pr, left_on="t", right_on="effective_from", by="model_id", direction="backward")
    ok = m["effective_to"].isna() | (m["t"] < m["effective_to"])
    cost = (
        m["tin"] / 1000 * m["input_price_per_1k"] + m["tout"] / 1000 * m["output_price_per_1k"]
    ).where(ok).round(6)

    out = np.full(n, np.nan)
    out[m["_row"].to_numpy()] = cost.to_numpy()
    return pd.Series(out, index=turns.index)


# --------------------------------------------------------------------------- SIEM correlation


def correlate_siem(
    alerts: pd.DataFrame,
    flows: pd.DataFrame,
    before_s: float = SIEM_BEFORE_S,
    after_s: float = SIEM_AFTER_S,
) -> pd.DataFrame:
    """Match each alert to flows on (src_ip, dst_ip, dst_port) with the flow in
    [alert - before_s, alert + after_s].

    Returns `alerts` plus: match_status (matched | ambiguous | unmatched | cloud_ids),
    n_candidates, matched_flow_id (nearest flow), matched_session_id, delta_s (alert - flow),
    candidate_flow_ids (pipe-separated, all candidates). `flows` should be the accepted flows.
    cloud-ids alerts (source 10.44.* or source_system == cloud-ids) come from outside Kestrel
    and are never matched.
    """
    res = alerts.copy()
    res["match_status"] = "unmatched"
    res["n_candidates"] = 0
    res["matched_flow_id"] = pd.Series(pd.NA, index=res.index, dtype="object")
    res["matched_session_id"] = pd.Series(pd.NA, index=res.index, dtype="object")
    res["delta_s"] = np.nan
    res["candidate_flow_ids"] = ""

    external = res["source_ip"].astype("object").map(lambda v: isinstance(v, str) and v.startswith("10.44."))
    if "source_system" in res.columns:
        external = external | res["source_system"].eq("cloud-ids")
    res.loc[external, "match_status"] = "cloud_ids"

    host_col = _first_col(res, ["destination_host", "destination_ip", "dest_host", "dst_host", "dst_ip"], "alert destination")
    port_col = _first_col(res, ["destination_port", "dest_port", "dst_port"], "alert port")

    a = pd.DataFrame(
        {
            "_i": np.arange(len(res)),
            "src_ip": res["source_ip"].astype("object").to_numpy(),
            "dst_ip": res[host_col].astype("object").to_numpy(),
            "dst_port": pd.to_numeric(res[port_col], errors="coerce").astype("Int64").to_numpy(),
            "alert_t": _ns(res["detected_at_utc"]).reset_index(drop=True),
        }
    )
    a = a[~external.to_numpy()].dropna(subset=["src_ip", "dst_ip", "dst_port", "alert_t"])
    f = pd.DataFrame(
        {
            "flow_id": flows["flow_id"].to_numpy(),
            "matched_session_id": flows["session_id"].to_numpy(),
            "src_ip": flows["src_ip"].astype("object").to_numpy(),
            "dst_ip": flows["dst_ip"].astype("object").to_numpy(),
            "dst_port": pd.to_numeric(flows["dst_port"], errors="coerce").astype("Int64").to_numpy(),
            "flow_t": _ns(flows["flow_time_utc"]).reset_index(drop=True),
        }
    ).dropna(subset=["src_ip", "dst_ip", "dst_port", "flow_t"])

    j = a.merge(f, on=["src_ip", "dst_ip", "dst_port"], how="inner")
    if j.empty:
        return res
    j["delta_s"] = (j["alert_t"] - j["flow_t"]).dt.total_seconds()
    j = j[(j["delta_s"] <= before_s) & (j["delta_s"] >= -after_s)]
    if j.empty:
        return res
    j["abs_d"] = j["delta_s"].abs()
    j = j.sort_values(["_i", "abs_d", "flow_id"])
    g = j.groupby("_i")
    nearest = g.head(1).set_index("_i")
    n_cand = g.size()
    cands = g["flow_id"].agg("|".join)

    pos = n_cand.index.to_numpy()
    idx = res.index[pos]
    res.loc[idx, "n_candidates"] = n_cand.to_numpy()
    res.loc[idx, "match_status"] = np.where(n_cand.to_numpy() == 1, "matched", "ambiguous")
    res.loc[idx, "matched_flow_id"] = nearest.loc[pos, "flow_id"].to_numpy()
    res.loc[idx, "matched_session_id"] = nearest.loc[pos, "matched_session_id"].to_numpy()
    res.loc[idx, "delta_s"] = nearest.loc[pos, "delta_s"].to_numpy()
    res.loc[idx, "candidate_flow_ids"] = cands.loc[pos].to_numpy()
    return res


def siem_sensitivity(
    alerts: pd.DataFrame,
    flows: pd.DataFrame,
    windows=(5, 30, 60, 120, 600),
    symmetric: bool = False,
    after_s: float = SIEM_AFTER_S,
) -> pd.DataFrame:
    """Counts per match_status for several window sizes (the table that justifies N)."""
    rows = []
    for w in windows:
        r = correlate_siem(alerts, flows, before_s=w, after_s=w if symmetric else after_s)
        vc = r["match_status"].value_counts()
        rows.append({"window_s": w, **{k: int(vc.get(k, 0)) for k in ("matched", "ambiguous", "unmatched", "cloud_ids")}})
    return pd.DataFrame(rows).set_index("window_s")


# --------------------------------------------------------------------------- per-source mapping


def _prepare_activity(activity: pd.DataFrame, agents: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    """Attach agent_sk, sandbox profile and policy_version_applied; flag rows with no policy."""
    act = activity.drop(columns=[c for c in ("agent_sk", "sandbox_profile_id") if c in activity.columns])
    act = act.merge(
        agents[["agent_id", "release_version", "agent_sk", "sandbox_profile_id"]].drop_duplicates(
            ["agent_id", "release_version"]
        ),
        on=["agent_id", "release_version"],
        how="left",
    )
    act["event_time_utc"] = _ns(act["event_time_utc"])
    act["ingest_time_utc"] = _ns(act["ingest_time_utc"])
    if "lateness_s" not in act.columns:
        act["lateness_s"] = (act["ingest_time_utc"] - act["event_time_utc"]).dt.total_seconds()
    act["policy_version_applied"] = _effective_version(act["sandbox_profile_id"], act["event_time_utc"], policies)
    act["quality_flags"] = _add_flag(
        _col(act, "quality_flags", ""),
        ~act["sandbox_profile_id"].isin(set(policies["sandbox_profile_id"])),
        "NO_POLICY_PROFILE",
    )
    return act


def _session_map(act: pd.DataFrame) -> pd.DataFrame:
    """One row per session from its accepted session.start: tenant, agent_sk, task, sandbox profile."""
    starts = act.loc[act["event_type"] == "session.start"].drop_duplicates("session_id")
    return starts.set_index("session_id")[["tenant_id", "agent_sk", "task_id", "sandbox_profile_id"]]


def _activity_base(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["activity_id"] = "act:" + df["event_id"]
    df["source_file"] = "agent_activity.parquet"
    df["source_format"] = "parquet"
    return df


def _lifecycle(act: pd.DataFrame) -> pd.DataFrame:
    lf = _activity_base(act.loc[act["event_type"].isin(LIFECYCLE_EVENTS)])
    lf["activity_type"] = "lifecycle"
    lf["activity_subtype"] = lf["event_type"]
    lf["risk_indicators"] = ""
    return lf


def _prompt_turns(act: pd.DataFrame, pricing: pd.DataFrame) -> pd.DataFrame:
    pt = _activity_base(act.loc[act["event_type"] == "llm.turn"])
    pt["activity_type"] = "prompt_turn"
    finish = _col(pt, "finish_reason")
    pt["activity_subtype"] = finish.where(finish.notna(), _col(pt, "content_source"))
    pt["target_resource"] = _col(pt, "model_id")
    pt["tokens_in"] = _col(pt, "input_tokens")
    pt["tokens_out"] = _col(pt, "output_tokens")
    pt["cost_usd"] = turn_cost(pt, pricing)
    no_price = (
        pt["cost_usd"].isna()
        & pd.to_numeric(pt["tokens_in"], errors="coerce").notna()
        & pd.to_numeric(pt["tokens_out"], errors="coerce").notna()
    )
    pt["quality_flags"] = _add_flag(pt["quality_flags"], no_price, "NO_PRICE")
    pt["risk_indicators"] = _as_pipe(_col(pt, "injection_indicators", ""))
    return pt


def _tool_calls(act: pd.DataFrame, policy_tools: pd.DataFrame) -> pd.DataFrame:
    tc = _activity_base(act.loc[act["event_type"] == "tool.call"])
    tc["activity_type"] = "tool_call"
    tc["activity_subtype"] = tc["tool_id"]
    tc["verdict"] = tc["status"]
    tc["is_policy_violation"] = tool_violations(tc, policy_tools)
    violated = tc["is_policy_violation"].fillna(False).to_numpy(dtype=bool)
    denied = (tc["status"] == "denied").to_numpy(dtype=bool)
    tc["risk_indicators"] = _union(
        pd.Series(np.where(denied, "TOOL_DENIED", ""), index=tc.index, dtype=object),
        pd.Series(np.where(violated, "POLICY_VIOLATION", ""), index=tc.index, dtype=object),
    )
    return tc


def _flows(silver: dict, sess: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    nf = silver["network_flows"].copy()
    for c in ("tenant_id", "agent_sk", "task_id", "sandbox_profile_id"):
        nf[c] = nf["session_id"].map(sess[c])
    nf["activity_id"] = "flow:" + nf["flow_id"]
    nf["source_file"] = "network_flows.csv"
    nf["source_format"] = "csv"
    nf["event_time_utc"] = _ns(nf["flow_time_utc"])
    nf["activity_type"] = "network_flow"
    nf["activity_subtype"] = _col(nf, "protocol")
    nf["status"] = _col(nf, "verdict")  # allowed | blocked | logged_only: kept as exported
    host = nf["dst_host"]
    ip_port = nf["dst_ip"].astype(str) + ":" + nf["dst_port"].astype(str)
    nf["target_resource"] = host.where(host.notna() & (host != ""), ip_port)
    nf["policy_version_applied"] = _effective_version(nf["sandbox_profile_id"], nf["event_time_utc"], policies)
    nf["is_policy_violation"] = egress_violations(
        nf, policies, silver["policy_egress"], silver["policy_ports"]
    )
    violated = nf["is_policy_violation"].fillna(False).to_numpy(dtype=bool)
    nf["risk_indicators"] = np.where(violated, "EGRESS_VIOLATION", "")
    nf["quality_flags"] = _add_flag(
        _col(nf, "quality_flags", ""),
        ~nf["sandbox_profile_id"].isin(set(policies["sandbox_profile_id"])),
        "NO_POLICY_PROFILE",
    )
    return nf


def _audit(silver: dict, sess: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    sa = silver["sandbox_audit"].copy()
    for c in ("tenant_id", "agent_sk", "task_id", "sandbox_profile_id"):
        sa[c] = sa["session_id"].map(sess[c])
    sa["activity_id"] = "audit:" + sa["audit_id"]
    sa["source_file"] = "sandbox_audit.log"
    sa["source_format"] = "syslog"
    sa["event_time_utc"] = _ns(sa["event_time_utc"])
    sa["activity_type"] = "sandbox_decision"
    sa["activity_subtype"] = _col(sa, "action")
    decision = sa["decision"].astype("object")
    sa["status"] = decision.str.lower()
    sa["verdict"] = decision
    sa["target_resource"] = _col(sa, "target")
    # The log states which policy version it applied; use the window join only where it is missing.
    own = pd.to_numeric(_col(sa, "policy_version"), errors="coerce").astype("Int64")
    fallback = _effective_version(sa["sandbox_profile_id"], sa["event_time_utc"], policies)
    sa["policy_version_applied"] = own.fillna(fallback)
    deny_reason = _col(sa, "reason", "").fillna("").astype(object)
    sa["risk_indicators"] = pd.Series(
        np.where(decision.eq("DENY").to_numpy(dtype=bool), deny_reason.to_numpy(dtype=object), ""),
        index=sa.index,
        dtype=object,
    )
    return sa


def _siem(silver: dict, sess: pd.DataFrame, flows: pd.DataFrame) -> pd.DataFrame:
    corr = correlate_siem(silver["siem_alerts"], flows)
    si = corr.copy()
    si["activity_id"] = "siem:" + si["alert_id"]
    si["source_file"] = "siem_alerts.json"
    si["source_format"] = "json"
    si["event_time_utc"] = _ns(si["detected_at_utc"])
    si["activity_type"] = "siem_alert"
    si["activity_subtype"] = _col(si, "rule")
    si["status"] = _col(si, "severity")
    si["verdict"] = _col(si, "severity")
    host_col = _first_col(si, ["destination_host", "destination_ip", "dest_host", "dst_host", "dst_ip"], "alert destination")
    port_col = _first_col(si, ["destination_port", "dest_port", "dst_port"], "alert port")
    si["target_resource"] = si[host_col].astype(str) + ":" + si[port_col].astype(str)
    si["session_id"] = si["matched_session_id"]
    for c in ("tenant_id", "agent_sk", "task_id"):
        si[c] = si["session_id"].map(sess[c])
    si["risk_indicators"] = ""
    flags = _col(si, "quality_flags", "")
    flags = _add_flag(flags, si["match_status"].eq("ambiguous"), "AMBIGUOUS_MATCH")
    flags = _add_flag(flags, si["match_status"].eq("cloud_ids"), "EXTERNAL_ALERT")
    flags = _add_flag(flags, si["match_status"].eq("unmatched"), "UNMATCHED_ALERT")
    si["quality_flags"] = flags
    return si


# --------------------------------------------------------------------------- assemble


def build_canonical(silver: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Map the six activity types into CANONICAL_COLUMNS and stack them."""
    agents = silver["agents"]
    policies = silver["policies"]

    act = _prepare_activity(silver["activity"], agents, policies)
    sess = _session_map(act)
    # every row of a session carries the task assigned on its session.start
    act["task_id"] = act["task_id"].where(act["task_id"].notna(), act["session_id"].map(sess["task_id"]))

    frames = [
        _lifecycle(act),
        _prompt_turns(act, silver["model_pricing"]),
        _tool_calls(act, silver["policy_tools"]),
    ]
    if "network_flows" in silver and not silver["network_flows"].empty:
        frames.append(_flows(silver, sess, policies))
    if "sandbox_audit" in silver and not silver["sandbox_audit"].empty:
        frames.append(_audit(silver, sess, policies))
    if "siem_alerts" in silver and not silver["siem_alerts"].empty:
        flows_raw = silver["network_flows"] if "network_flows" in silver else silver["siem_alerts"].iloc[0:0]
        frames.append(_siem(silver, sess, flows_raw))

    canonical = pd.concat([_shape(f) for f in frames], ignore_index=True)
    return canonical[CANONICAL_COLUMNS]


def canonical_checks(df: pd.DataFrame) -> pd.Series:
    """Promises the canonical table makes. Every entry must be True."""
    utc = "datetime64[ns, UTC]"
    activity_rows = df["activity_type"].isin(["lifecycle", "prompt_turn", "tool_call"])
    not_turn = df["activity_type"] != "prompt_turn"
    checks = {
        "activity_id unique": df["activity_id"].is_unique,
        "columns are exactly CANONICAL_COLUMNS": list(df.columns) == CANONICAL_COLUMNS,
        "event_time_utc is UTC and complete": str(df["event_time_utc"].dtype) == utc and df["event_time_utc"].notna().all(),
        "ingest_time_utc is UTC": str(df["ingest_time_utc"].dtype) == utc,
        "activity_type in the six values": df["activity_type"].isin(ACTIVITY_TYPES).all(),
        "source_file and source_format complete": df[["source_file", "source_format"]].notna().all().all(),
        "activity rows have tenant_id and agent_sk": df.loc[activity_rows, ["tenant_id", "agent_sk"]].notna().all().all(),
        "tokens and cost only on prompt turns": df.loc[not_turn, ["tokens_in", "tokens_out", "cost_usd"]].isna().all().all(),
        "is_policy_violation only on tool calls and flows": df.loc[
            ~df["activity_type"].isin(["tool_call", "network_flow"]), "is_policy_violation"
        ].isna().all(),
    }
    return pd.Series({k: bool(v) for k, v in checks.items()})