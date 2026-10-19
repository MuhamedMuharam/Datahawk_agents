"""Phase 4: integrate the silver frames into one canonical activity table.

Maps the six activity types into canonical columns, joins effective policies,
correlates SIEM alerts, computes risk indicators and costs, and assembles the table.

Decisions implemented here (write them into docs/data_dictionary.md):
  * agent_sk / sandbox profile: resolved from the row's own (agent_id, release_version).
  * Policy version: the version whose [effective_from, effective_to) holds event_time_utc.
    Overlaps were already resolved in clean_policies. Audit log versions are retained
    as evidence and disagreements with the effective version are flagged.
  * is_policy_violation is only evaluated for tool calls and network_flows rows. It is <NA> on
    every other row, and <NA> where the agent has no policy (NO_POLICY_PROFILE).
  * cost_usd only on prompt turns, null when a token count or a price is null (NO_PRICE).
  * ingest_time_utc / lateness_s exist only for activity rows; null for network_flows, audit, SIEM.
  * SIEM correlation: network_flows row within [alert - SIEM_BEFORE_S, alert + SIEM_AFTER_S] on
    (src_ip, dst_ip, dst_port); exactly one row = matched, several = ambiguous (nearest
    attached, all candidates kept), none = unmatched; alerts whose source IP never appears in
    network_flows are their own category (NON_KESTREL_SOURCE).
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
SIEM_AFTER_S = getattr(_cfg, "SIEM_WINDOW_AFTER_S", 60)

ACTIVITY_TYPES = [
    "lifecycle",
    "prompt_turn",
    "tool_call",
    "network_flow",
    "sandbox_decision",
    "siem_alert",
]

EVIDENCE_TABLES = ["siem_correlation", "siem_correlation_candidates", "audit_policy_evidence"]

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


# --------------------------------------------------------------------------- helpers


def _ns(s: pd.Series) -> pd.Series:
    """Timestamps as tz-aware UTC at nanosecond resolution (merge_asof needs identical dtypes)."""
    return pd.to_datetime(s, utc=True).astype("datetime64[ns, UTC]")


def _col(df: pd.DataFrame, name: str, default=pd.NA) -> pd.Series:
    """Column `name` if the frame has it, else a column filled with `default` (same index)."""
    if name in df.columns:
        return df[name]
    return pd.Series(default, index=df.index, dtype="object")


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
    """Force exactly CANONICAL_COLUMNS with a fixed dtype per column, so frames concat cleanly.

    Columns a source does not have are created empty (NaT, <NA>, NaN or "" depending on type).
    """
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

    How: merge_asof takes, for each row, the latest policy version of the same profile that
    started at or before `when`; the row keeps it only if `when` is also before that
    version's effective_to (or the version is still open).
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
    network_flows: pd.DataFrame,
    policies: pd.DataFrame,
    policy_egress: pd.DataFrame,
    policy_ports: pd.DataFrame,
) -> pd.Series:
    """True where a network_flows row breaks the effective egress policy.

    Checked in this order: the version denies all egress (no network block) -> violation;
    dst_port is in the denied ports -> violation; no hostname, even after resolving the
    raw IP with ip_to_host -> violation; otherwise the hostname must match an allowlist
    pattern (fnmatch, so '*.public-data.example' works). Needs sandbox_profile_id and policy_version_applied on `network_flows`.
    <NA> where there is no effective policy.
    """
    out = pd.Series(pd.NA, index=network_flows.index, dtype="boolean")

    # Look-up tables keyed by (sandbox_profile_id, policy_version).

    mode = {
        (p, int(v)): e
        for p, v, e in zip(policies["sandbox_profile_id"], policies["policy_version"], policies["egress_mode"])
    }
    ecol, pcol = "egress_pattern", "denied_port"
    patterns: dict[tuple, list[str]] = {}
    for p, v, h in zip(policy_egress["sandbox_profile_id"], policy_egress["policy_version"], policy_egress[ecol]):
        patterns.setdefault((p, int(v)), []).append(str(h).lower())
    denied: dict[tuple, set[int]] = {}
    for p, v, port in zip(policy_ports["sandbox_profile_id"], policy_ports["policy_version"], policy_ports[pcol]):
        denied.setdefault((p, int(v)), set()).add(int(port))

    m = network_flows["policy_version_applied"].notna()
    if not m.any():
        return out
    sub = network_flows.loc[m]
    ports = pd.to_numeric(sub["dst_port"], errors="coerce")
    # A row without dst_host (connection to a raw IP) is checked with the hostname that other
    # network_flows rows show for the same dst_ip; it stays without a host if none is known.
    hosts = sub["dst_host"].fillna(sub["dst_ip"].map(ip_to_host(network_flows)))
    result = []
    for prof, ver, host, port in zip(
        sub["sandbox_profile_id"], sub["policy_version_applied"], hosts, ports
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


def ip_to_host(network_flows: pd.DataFrame) -> pd.Series:
    """dst_ip -> dst_host, learned from the network_flows rows that have both.

    Only IPs that always appear with the same single hostname are kept, so a raw-IP row
    is resolved only when the answer is unambiguous.
    """
    known = network_flows.dropna(subset=["dst_ip", "dst_host"])
    hosts = known.groupby("dst_ip")["dst_host"].unique()
    return hosts[hosts.str.len() == 1].str[0]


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

    # Latest price row of the same model that started at or before the turn; kept only if the
    # turn is also before that row's effective_to (or the row is still open).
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
    network_flows: pd.DataFrame,
    before_s: float = SIEM_BEFORE_S,
    after_s: float = SIEM_AFTER_S,
) -> pd.DataFrame:
    """Correlation summary, preserving the original DataFrame API for notebooks."""
    return correlate_siem_with_evidence(alerts, network_flows, before_s, after_s)[0]


def correlate_siem_with_evidence(
    alerts: pd.DataFrame,
    network_flows: pd.DataFrame,
    before_s: float = SIEM_BEFORE_S,
    after_s: float = SIEM_AFTER_S,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Match each alert to network_flows rows on (src_ip, dst_ip, dst_port) whose flow_time_utc
    is in [alert - before_s, alert + after_s].

    Steps: mark alerts whose source IP never appears in network_flows (non-Kestrel source); join the other alerts to network_flows on the address triple;
    keep the pairs inside the time window; per alert, count the candidates (1 = matched,
    >1 = ambiguous, 0 = unmatched) and attach the nearest one.

    Returns `alerts` plus: match_status (matched | ambiguous | unmatched | non_kestrel_source),
    n_candidates, matched_flow_id (nearest network_flows row), matched_session_id,
    delta_s (alert - flow time), candidate_flow_ids (pipe-separated, all candidates).
    `network_flows` should be the accepted (silver) network_flows.
    Returns (summary, candidate evidence). External classification depends on observed
    source IP membership, not a hardcoded source-system or IP-range rule.
    """
    if before_s < 0 or after_s < 0:
        raise ValueError("SIEM time tolerances must be nonnegative")
    evidence = pd.DataFrame({
        "alert_id": pd.Series(dtype="object"), "flow_id": pd.Series(dtype="object"),
        "session_id": pd.Series(dtype="object"),
        "alert_time_utc": pd.Series(dtype="datetime64[ns, UTC]"),
        "flow_time_utc": pd.Series(dtype="datetime64[ns, UTC]"),
        "delta_s": pd.Series(dtype="float64"), "selected": pd.Series(dtype="bool"),
    })
    res = alerts.copy()
    res["match_status"] = "unmatched"
    res["n_candidates"] = 0
    res["matched_flow_id"] = pd.Series(pd.NA, index=res.index, dtype="object")
    res["matched_session_id"] = pd.Series(pd.NA, index=res.index, dtype="object")
    res["delta_s"] = np.nan
    res["candidate_flow_ids"] = ""

    # Non-Kestrel source: the attacker IP never appears as a src_ip in network_flows, so the
    # attack did not come from a Kestrel sandbox and there is nothing on our side to match.
    external = ~res["source_ip"].isin(set(network_flows["src_ip"].dropna()))
    res.loc[external, "match_status"] = "non_kestrel_source"

    host_col, port_col = "destination_host", "destination_port"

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
            "flow_id": network_flows["flow_id"].to_numpy(),
            "matched_session_id": network_flows["session_id"].to_numpy(),
            "src_ip": network_flows["src_ip"].astype("object").to_numpy(),
            "dst_ip": network_flows["dst_ip"].astype("object").to_numpy(),
            "dst_port": pd.to_numeric(network_flows["dst_port"], errors="coerce").astype("Int64").to_numpy(),
            "flow_t": _ns(network_flows["flow_time_utc"]).reset_index(drop=True),
        }
    ).dropna(subset=["src_ip", "dst_ip", "dst_port", "flow_t"])

    # Every (alert, network_flows row) pair with the same address triple, then the time window.
    j = a.merge(f, on=["src_ip", "dst_ip", "dst_port"], how="inner")
    if j.empty:
        return res, evidence
    j["delta_s"] = (j["alert_t"] - j["flow_t"]).dt.total_seconds()
    j = j[(j["delta_s"] <= before_s) & (j["delta_s"] >= -after_s)]
    if j.empty:
        return res, evidence
    # Per alert: nearest candidate first, then count candidates and list them.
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
    evidence = pd.DataFrame({
        "alert_id": res["alert_id"].iloc[j["_i"].to_numpy()].to_numpy(),
        "flow_id": j["flow_id"].to_numpy(),
        "session_id": j["matched_session_id"].to_numpy(),
        "alert_time_utc": j["alert_t"].array,
        "flow_time_utc": j["flow_t"].array,
        "delta_s": j["delta_s"].to_numpy(),
        "selected": ~j["_i"].duplicated().to_numpy(),
    })
    return res, evidence


def siem_sensitivity(
    alerts: pd.DataFrame,
    network_flows: pd.DataFrame,
    windows=(5, 30, 60, 120, 600),
    symmetric: bool = True,
    after_s: float = SIEM_AFTER_S,
) -> pd.DataFrame:
    """Counts per match_status for several window sizes (the table that justifies N)."""
    rows = []
    for w in windows:
        r = correlate_siem(alerts, network_flows, before_s=w, after_s=w if symmetric else after_s)
        vc = r["match_status"].value_counts()
        rows.append({"window_s": w, **{k: int(vc.get(k, 0)) for k in ("matched", "ambiguous", "unmatched", "non_kestrel_source")}})
    return pd.DataFrame(rows).set_index("window_s")


# --------------------------------------------------------------------------- per-source mapping


def _prepare_activity(activity: pd.DataFrame, agents: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    """Resolve the explicit agent/version only inside its Type-2 validity window."""
    act = activity.drop(columns=[c for c in ("agent_sk", "sandbox_profile_id", "valid_from", "valid_to") if c in activity.columns])
    act = act.merge(
        agents[["agent_id", "release_version", "agent_sk", "sandbox_profile_id", "valid_from", "valid_to"]],
        on=["agent_id", "release_version"],
        how="left",
        validate="many_to_one",
    )
    act["event_time_utc"] = _ns(act["event_time_utc"])
    act["ingest_time_utc"] = _ns(act["ingest_time_utc"])
    invalid = (act["agent_sk"].isna() | act["valid_from"].isna()
               | act["event_time_utc"].lt(act["valid_from"])
               | (act["valid_to"].notna() & act["event_time_utc"].ge(act["valid_to"])))
    if invalid.any():
        raise ValueError(f"{int(invalid.sum())} activity records have no valid agent version at event time; "
                         "run cleaning to retain them as rejects")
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
    """Columns every activity-sourced row shares: activity_id ('act:' + event_id), source file and format."""
    df = df.copy()
    df["activity_id"] = "act:" + df["event_id"]
    df["source_file"] = "agent_activity.parquet"
    df["source_format"] = "parquet"
    return df


def _lifecycle(act: pd.DataFrame) -> pd.DataFrame:
    """session.start / session.end / session.error rows -> activity_type 'lifecycle'."""
    lf = _activity_base(act.loc[act["event_type"].isin(LIFECYCLE_EVENTS)])
    lf["activity_type"] = "lifecycle"
    lf["activity_subtype"] = lf["event_type"]
    lf["risk_indicators"] = ""
    return lf


def _prompt_turns(act: pd.DataFrame, pricing: pd.DataFrame) -> pd.DataFrame:
    """llm.turn rows -> 'prompt_turn': tokens, cost at the effective price, injection indicators as risk."""
    pt = _activity_base(act.loc[act["event_type"] == "llm.turn"])
    pt["activity_type"] = "prompt_turn"
    # Source-specific attributes remain in silver, joined by event_id/activity_id.
    pt["activity_subtype"] = pt["event_type"]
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
    """tool.call rows -> 'tool_call': allowlist check (is_policy_violation), denials and violations as risk."""
    tc = _activity_base(act.loc[act["event_type"] == "tool.call"])
    tc["activity_type"] = "tool_call"
    tc["activity_subtype"] = tc["event_type"]
    # verdict = the platform's enforcement decision: a denied call was blocked, any other ran.
    tc["verdict"] = np.where(tc["status"].eq("denied"), "blocked", "allowed")
    tc["is_policy_violation"] = tool_violations(tc, policy_tools)
    violated = tc["is_policy_violation"].fillna(False).to_numpy(dtype=bool)
    denied = (tc["status"] == "denied").to_numpy(dtype=bool)
    tc["risk_indicators"] = _union(
        pd.Series(np.where(denied, "TOOL_DENIED", ""), index=tc.index, dtype=object),
        pd.Series(np.where(violated, "POLICY_VIOLATION", ""), index=tc.index, dtype=object),
    )
    return tc


def _network_flows(silver: dict, sess: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    """network_flows rows -> 'network_flow': keys from the session, policy version, egress check."""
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
    nf["quality_flags"] = _add_flag(
        nf["quality_flags"],
        nf["dst_host"].isna() & nf["dst_ip"].isin(ip_to_host(nf).index),
        "DST_HOST_RESOLVED_FROM_IP",
    )
    return nf


def _audit(silver: dict, sess: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    """Audit rows use the effective policy; preserve the logged version as evidence."""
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
    own = pd.to_numeric(_col(sa, "policy_version"), errors="coerce").astype("Int64")
    effective = _effective_version(sa["sandbox_profile_id"], sa["event_time_utc"], policies)
    sa["policy_version_logged"] = own
    sa["policy_version_applied"] = effective
    sa["policy_version_mismatch"] = own.notna() & effective.notna() & own.ne(effective)
    sa["quality_flags"] = _add_flag(_col(sa, "quality_flags", ""),
                                    sa["policy_version_mismatch"].fillna(False), "POLICY_VERSION_MISMATCH")
    sa["quality_flags"] = _add_flag(sa["quality_flags"], effective.isna(), "NO_EFFECTIVE_POLICY")
    deny_reason = _col(sa, "reason", "").fillna("").astype(object)
    sa["risk_indicators"] = pd.Series(
        np.where(decision.eq("DENY").to_numpy(dtype=bool), deny_reason.to_numpy(dtype=object), ""),
        index=sa.index,
        dtype=object,
    )
    return sa


def _siem(silver: dict, sess: pd.DataFrame, network_flows: pd.DataFrame,
          correlation: pd.DataFrame | None = None) -> pd.DataFrame:
    """siem_alerts rows -> 'siem_alert': linked to a session through the matched network_flows row."""
    corr = correlation if correlation is not None else correlate_siem(silver["siem_alerts"], network_flows)
    si = corr.copy()
    si["activity_id"] = "siem:" + si["alert_id"]
    si["source_file"] = "siem_alerts.json"
    si["source_format"] = "json"
    si["event_time_utc"] = _ns(si["detected_at_utc"])
    si["activity_type"] = "siem_alert"
    si["activity_subtype"] = _col(si, "rule")
    si["status"] = _col(si, "severity")
    # verdict stays empty: the platform took no decision on an alert, and the severity is the
    # target's opinion (kept in risk_indicators).
    si["target_resource"] = si["destination_host"].astype(str) + ":" + si["destination_port"].astype(str)
    si["session_id"] = si["matched_session_id"]
    for c in ("tenant_id", "agent_sk", "task_id"):
        si[c] = si["session_id"].map(sess[c])
    # MITRE technique and the target system's severity, kept as signals (the severity is the
    # target's opinion, not our verdict).
    si["risk_indicators"] = _union(
        _col(si, "technique_id", "").fillna("").astype(object),
        ("severity_" + _col(si, "severity", "").fillna("").astype(str)).where(_col(si, "severity").notna(), ""),
    )
    flags = _col(si, "quality_flags", "")
    flags = _add_flag(flags, si["match_status"].eq("ambiguous"), "AMBIGUOUS_MATCH")
    flags = _add_flag(flags, si["match_status"].eq("non_kestrel_source"), "NON_KESTREL_SOURCE")
    flags = _add_flag(flags, si["match_status"].eq("unmatched"), "UNMATCHED_ALERT")
    si["quality_flags"] = flags
    return si


# --------------------------------------------------------------------------- assemble


def build_canonical(silver: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Compatibility API: return only the canonical table."""
    return build_integration(silver)["canonical_activity"]


def build_integration(silver: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Map the six activity types into CANONICAL_COLUMNS and stack them.

    1. activity rows get agent_sk, sandbox profile and policy_version_applied (_prepare_activity)
    2. one row per session from its session.start (_session_map), used by network_flows,
       sandbox_audit and siem_alerts to inherit tenant / agent_sk / task / profile
    3. each source is mapped by its own function, then _shape gives all of them the same
       columns and types, and pd.concat stacks them
    """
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
    audit_evidence = pd.DataFrame(columns=[
        "activity_id", "audit_id", "source_file", "source_line", "session_id", "event_time_utc",
        "sandbox_profile_id", "policy_version_logged", "policy_version_applied",
        "policy_version_mismatch", "quality_flags",
    ])
    if "network_flows" in silver and not silver["network_flows"].empty:
        frames.append(_network_flows(silver, sess, policies))
    if "sandbox_audit" in silver and not silver["sandbox_audit"].empty:
        audit = _audit(silver, sess, policies)
        audit_evidence = audit[list(audit_evidence.columns)].copy()
        frames.append(audit)
    alerts = silver.get("siem_alerts", pd.DataFrame(columns=[
        "alert_id", "source_ip", "destination_host", "destination_port", "detected_at_utc"]))
    network_flows = silver.get("network_flows", pd.DataFrame(columns=[
        "flow_id", "session_id", "src_ip", "dst_ip", "dst_port", "flow_time_utc"]))
    correlation, candidates = correlate_siem_with_evidence(alerts, network_flows)
    correlation["activity_id"] = "siem:" + correlation["alert_id"]
    if "siem_alerts" in silver and not silver["siem_alerts"].empty:
        frames.append(_siem(silver, sess, network_flows, correlation))

    canonical = pd.concat([_shape(f) for f in frames], ignore_index=True)
    return {"canonical_activity": canonical[CANONICAL_COLUMNS],
            "siem_correlation": correlation, "siem_correlation_candidates": candidates,
            "audit_policy_evidence": audit_evidence}


def canonical_checks(df: pd.DataFrame, silver: dict[str, pd.DataFrame] | None = None,
                     evidence: dict[str, pd.DataFrame] | None = None) -> pd.Series:
    """Promises the canonical table makes. Every entry must be True.

    With `silver`, also checks that every accepted silver row became exactly one canonical row.
    """
    utc = "datetime64[ns, UTC]"
    activity_rows = df["activity_type"].isin(["lifecycle", "prompt_turn", "tool_call"])
    not_turn = df["activity_type"] != "prompt_turn"
    checks = {
        "activity_id unique": df["activity_id"].is_unique,
        "columns are exactly CANONICAL_COLUMNS": list(df.columns) == CANONICAL_COLUMNS,
        "event_time_utc is UTC and complete": str(df["event_time_utc"].dtype) == utc and df["event_time_utc"].notna().all(),
        "ingest_time_utc is UTC": str(df["ingest_time_utc"].dtype) == utc,
        "activity_type in the six values": df["activity_type"].isin(ACTIVITY_TYPES).all(),
        "prompt/tool subtypes preserve source event names": (
            df.loc[df["activity_type"].eq("prompt_turn"), "activity_subtype"].eq("llm.turn").all()
            and df.loc[df["activity_type"].eq("tool_call"), "activity_subtype"].eq("tool.call").all()),
        "source_file and source_format complete": df[["source_file", "source_format"]].notna().all().all(),
        "activity rows have tenant_id and agent_sk": df.loc[activity_rows, ["tenant_id", "agent_sk"]].notna().all().all(),
        "tokens and cost only on prompt turns": df.loc[not_turn, ["tokens_in", "tokens_out", "cost_usd"]].isna().all().all(),
        "is_policy_violation only on tool calls and network_flows": df.loc[
            ~df["activity_type"].isin(["tool_call", "network_flow"]), "is_policy_violation"
        ].isna().all(),
    }
    if silver is not None:
        expected = sum(len(silver[k]) for k in ("activity", "network_flows", "sandbox_audit", "siem_alerts") if k in silver)
        checks["one canonical row per accepted silver row"] = len(df) == expected
        agents = silver["agents"].set_index("agent_sk")
        valid_from = df["agent_sk"].map(agents["valid_from"])
        valid_to = df["agent_sk"].map(agents["valid_to"])
        resolved = df["agent_sk"].notna()
        valid = valid_from.notna() & df["event_time_utc"].ge(valid_from) & (
            valid_to.isna() | df["event_time_utc"].lt(valid_to))
        checks["resolved agent keys valid at event time"] = valid.loc[resolved].all()
    if evidence is not None:
        summary, candidates = evidence["siem_correlation"], evidence["siem_correlation_candidates"]
        counts = candidates.groupby("alert_id").size()
        checks["one correlation summary per alert"] = (summary["alert_id"].is_unique
            and len(summary) == len(df.loc[df["activity_type"].eq("siem_alert")]))
        checks["all candidate evidence retained"] = (
            summary["alert_id"].map(counts).fillna(0).eq(summary["n_candidates"]).all()
            and len(candidates) == summary["n_candidates"].sum())
        selected = candidates.loc[candidates["selected"]]
        checks["one selected candidate per correlated alert"] = (
            selected["alert_id"].is_unique
            and len(selected) == summary["n_candidates"].gt(0).sum())
        checks["one audit evidence row per decision"] = (
            len(evidence["audit_policy_evidence"]) == df["activity_type"].eq("sandbox_decision").sum())
    return pd.Series({k: bool(v) for k, v in checks.items()})
