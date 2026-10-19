"""Phase 5: the four Milestone 1 metrics (1, 2, 8, 9), computed in pandas.

Every function returns a dict with two keys:
    "values" -> DataFrame / Series / dict with the numbers
    "policy" -> dict with the four required policies (denominator, population
                filter, late-event policy, null policy) plus any extra choice

Inputs (all curated output of phases 3-4, never bronze):
    activity   silver activity: accepted rows only, one row per event
               (event_type, session_id, event_time_utc, sequence_number,
               latency_ms, lateness_s)
    canonical  canonical_activity table from integrate.build_canonical
               (SIEM status is read from its quality_flags; tokens and cost
               from its prompt_turn rows)
    rejects    fact_rejected_record (source_file, source_line, reason, ...)
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from . import config

LATE_S = 10                                   # spec: late = lateness > 10 s
TERMINAL_TYPES = ("session.end", "session.error")
PCTS = (0.50, 0.95)


# --------------------------------------------------------------------------- #
# Shared helper: one row per session
# --------------------------------------------------------------------------- #
def session_table(activity: pd.DataFrame) -> pd.DataFrame:
    """One row per session_id found in the accepted activity."""
    a = activity
    start = (a[a["event_type"] == "session.start"]
             .groupby("session_id")["event_time_utc"].min().rename("start_time"))
    term = (a[a["event_type"].isin(TERMINAL_TYPES)]
            .sort_values("event_time_utc")
            .groupby("session_id")
            .agg(terminal_type=("event_type", "first"),
                 terminal_time=("event_time_utc", "first"),
                 terminal_latency_ms=("latency_ms", "first")))
    turns = (a[a["event_type"] == "llm.turn"]
             .groupby("session_id").size().rename("n_turns"))
    seq = a.groupby("session_id")["sequence_number"].agg(
        min_seq="min", max_seq="max", n_seq="nunique")
    body = a[a["event_type"].isin(["llm.turn", "tool.call"])]
    lat = body.groupby("session_id")["latency_ms"].sum(min_count=1).rename("latency_sum_ms")

    s = (pd.DataFrame(index=pd.Index(a["session_id"].unique(), name="session_id"))
         .join([start, term, turns, seq, lat]))
    s["n_turns"] = s["n_turns"].fillna(0).astype(int)
    s["is_terminal"] = s["terminal_type"].notna()
    s["duration_s"] = (s["terminal_time"] - s["start_time"]).dt.total_seconds()
    return s


# --------------------------------------------------------------------------- #
# Metric 1: session volume, success rate, error rate
# --------------------------------------------------------------------------- #
def metric_1_sessions(activity: pd.DataFrame) -> dict:
    s = session_table(activity)
    term = s[s["is_terminal"]]
    n = len(term)
    ok = int((term["terminal_type"] == "session.end").sum())
    err = int((term["terminal_type"] == "session.error").sum())
    values = {
        "sessions_seen": len(s),
        "session_volume (terminal)": n,
        "sessions_without_terminal": int((~s["is_terminal"]).sum()),
        "successful": ok,
        "errored": err,
        "success_rate": ok / n if n else np.nan,
        "error_rate": err / n if n else np.nan,
    }
    policy = {
        "denominator": "terminal sessions (a session.end or session.error row)",
        "population": "accepted activity rows only; sessions without a terminal "
                      "row are excluded here and counted as incomplete in metric 8a",
        "late_events": "included (late is not wrong in batch)",
        "nulls": "none used; session outcome comes from the event type, not from status",
    }
    return {"values": values, "policy": policy}


# --------------------------------------------------------------------------- #
# Metric 2: p50 / p95 session duration (+ latency_ms cross-check)
# --------------------------------------------------------------------------- #
def metric_2_duration(activity: pd.DataFrame, tolerance_s: float = 1.0) -> dict:
    s = session_table(activity)
    term = s[s["is_terminal"] & s["start_time"].notna()]
    d = term["duration_s"]
    negative = int((d < 0).sum())

    q = d.quantile(list(PCTS), interpolation="linear")
    values = {
        "sessions": len(d),
        "p50_s": float(q.loc[0.50]),
        "p95_s": float(q.loc[0.95]),
        "negative_durations": negative,
    }

    # Cross-check only. In this pack the terminal row's latency_ms is the session's own
    # end-to-end time, so it must equal the duration we derive from the two event_times.
    # Disagree = |terminal latency_ms / 1000 - duration| > tolerance_s.
    chk = term.dropna(subset=["terminal_latency_ms"])
    diff = (chk["terminal_latency_ms"].abs() / 1000 - chk["duration_s"]).abs()
    disagree = diff > tolerance_s
    values["crosscheck_sessions"] = len(chk)
    values["crosscheck_disagree"] = int(disagree.sum())
    values["crosscheck_disagree_rate"] = float(disagree.mean()) if len(chk) else np.nan
    # Second check: turn + tool latencies can never add up to more than the duration.
    body = term.dropna(subset=["latency_sum_ms"])
    values["body_latency_exceeds_duration"] = int(
        (body["latency_sum_ms"].abs() / 1000 > body["duration_s"] + tolerance_s).sum())

    policy = {
        "denominator": "terminal sessions that also have a session.start",
        "definition": "terminal event_time_utc - session.start event_time_utc, in seconds",
        "percentile": "pandas quantile, interpolation='linear' (exact, not approximate)",
        "population": "accepted rows only; non-terminal sessions excluded",
        "late_events": "included; event_time (not ingest_time) is used for both ends",
        "nulls": "sessions whose terminal row has no latency_ms are skipped in the cross-check",
        "crosscheck": f"disagree = |terminal latency_ms/1000 - derived duration| > {tolerance_s}s; "
                      "latency_ms is never used to compute the metric itself",
    }
    return {"values": values, "policy": policy}


# --------------------------------------------------------------------------- #
# Metric 8a: trace completeness
# --------------------------------------------------------------------------- #
def metric_8a_trace_completeness(activity: pd.DataFrame) -> dict:
    s = session_table(activity)
    term = s[s["is_terminal"]]
    has_turn = term["n_turns"] >= 1
    # no gap: the distinct accepted sequence numbers are exactly 1..max
    no_gap = (term["min_seq"] == 1) & (term["n_seq"] == term["max_seq"])
    complete = has_turn & no_gap
    n = len(term)
    values = {
        "terminal_sessions": n,
        "complete": int(complete.sum()),
        "trace_completeness": float(complete.mean()) if n else np.nan,
        "fail_no_llm_turn": int((~has_turn).sum()),
        "fail_sequence_gap": int((~no_gap).sum()),
        "fail_both": int((~has_turn & ~no_gap).sum()),
    }
    policy = {
        "denominator": "terminal sessions",
        "definition": ">= 1 llm.turn AND accepted sequence_numbers are exactly 1..max (no gap)",
        "population": "accepted rows only",
        "late_events": "included",
        "nulls": "a null sequence_number counts as a gap",
        "caveat": "gaps can be caused by OUR rejections (e.g. a turn rejected for a "
                  "missing status), not only by lost events",
    }
    return {"values": values, "policy": policy}


# --------------------------------------------------------------------------- #
# Metric 8b: SIEM correlation coverage
# --------------------------------------------------------------------------- #
def _has_flag(flags: pd.Series, flag: str) -> pd.Series:
    return flags.fillna("").str.contains(rf"(?:^|\|){flag}(?:\||$)", regex=True)


def siem_status(canonical: pd.DataFrame) -> pd.Series:
    """Correlation status of every SIEM row of the canonical table.

    integrate.py flags AMBIGUOUS_MATCH, NON_KESTREL_SOURCE and UNMATCHED_ALERT; a SIEM row
    with none of them (and a session_id) was matched to exactly one flow.
    """
    s = canonical[canonical["activity_type"] == "siem_alert"]
    f = s["quality_flags"]
    status = pd.Series("matched", index=s.index)
    status[_has_flag(f, "UNMATCHED_ALERT")] = "unmatched"
    status[_has_flag(f, "AMBIGUOUS_MATCH")] = "ambiguous"
    status[_has_flag(f, "NON_KESTREL_SOURCE")] = "external"
    return status


def metric_8b_correlation_coverage(canonical: pd.DataFrame,
                                   before_s: float = config.SIEM_WINDOW_BEFORE_S,
                                   after_s: float = config.SIEM_WINDOW_AFTER_S) -> dict:
    status = siem_status(canonical)
    c = status.value_counts()
    total = len(status)
    m, amb = int(c.get("matched", 0)), int(c.get("ambiguous", 0))
    unm, ext = int(c.get("unmatched", 0)), int(c.get("external", 0))
    internal = total - ext
    sid = canonical.loc[status.index, "session_id"]
    values = {
        "alerts": total, "matched": m, "ambiguous": amb,
        "unmatched": unm, "external": ext,
        "matched_rows_without_session_id (must be 0)": int(sid[status == "matched"].isna().sum()),
        "coverage_strict (matched / all)": m / total if total else np.nan,
        "coverage_incl_ambiguous ((matched+ambiguous) / all)": (m + amb) / total if total else np.nan,
        "coverage_excl_external (matched / (all - external))": m / internal if internal else np.nan,
        "coverage_excl_external_incl_ambiguous": (m + amb) / internal if internal else np.nan,
    }
    policy = {
        "denominator": "all SIEM alerts; also shown without the external alerts (source IP never seen in network_flows)",
        "definition": "alert linked to a session through a network flow",
        "rule": f"src_ip = source_ip, dst_ip = destination host, dst_port = destination port, "
                f"flow in [alert - {before_s:g} s, alert + {after_s:g} s]",
        "ambiguous": "several candidate flows; nearest flow attached and flagged AMBIGUOUS_MATCH; "
                     "shown with and without",
        "external": "alerts whose source IP never appears in network_flows (attacker outside "
                    "Kestrel); never forced, reported as their own category",
        "late_events": "not applicable (alerts have no ingest_time)",
        "nulls": "alerts with a missing key field cannot match and count as unmatched",
    }
    return {"values": values, "policy": policy}


# --------------------------------------------------------------------------- #
# Metric 9a: rejected-record rate
# --------------------------------------------------------------------------- #
DEFAULT_RECEIVED_KEYS = ["activity", "network_flows", "sandbox_audit", "sandbox_audit_unparsed",
                         "siem_alerts", "tenants", "agents", "tools", "model_pricing", "policies"]
FALLBACK_FILE = {"sandbox_audit_unparsed": "sandbox_audit.log"}


def received_counts(bronze: dict, keys: list[str] | None = None) -> pd.Series:
    """Rows received per source_file, from the bronze frames (missing keys are skipped)."""
    parts = []
    for k in (keys or DEFAULT_RECEIVED_KEYS):
        if k not in bronze:
            continue
        df = bronze[k]
        if "source_file" in df.columns:
            parts.append(df["source_file"])
        elif k in FALLBACK_FILE:
            parts.append(pd.Series(FALLBACK_FILE[k], index=range(len(df))))
    return pd.concat(parts).value_counts().rename("received")


def metric_9a_rejected_rate(rejects: pd.DataFrame, received: pd.Series) -> dict:
    rej_file = rejects.groupby("source_file").size().rename("rejected")
    per_file = pd.concat([received.rename("received"), rej_file], axis=1).fillna(0).astype(int)
    per_file["rejected_rate"] = per_file["rejected"] / per_file["received"]
    overall = per_file["rejected"].sum() / per_file["received"].sum()
    per_reason = (rejects.groupby(["source_file", "reason"]).size().rename("rejected").reset_index())
    per_reason["share_of_file_received"] = per_reason.apply(
        lambda r: r["rejected"] / received.get(r["source_file"], np.nan), axis=1)
    values = {"overall_rate": float(overall), "received": int(per_file["received"].sum()),
              "rejected": int(per_file["rejected"].sum()),
              "per_file": per_file, "per_reason": per_reason}
    policy = {
        "denominator": "raw rows received, INCLUDING duplicates and unparseable lines",
        "population": "every batch file that went through cleaning",
        "late_events": "LATE_BEYOND_WATERMARK is not applied in batch (streaming rule, M2)",
        "nulls": "rows rejected for a missing required field are counted like any reject",
        "one_reason": "each rejected record carries exactly one reason (first in the spec order)",
    }
    return {"values": values, "policy": policy}


# --------------------------------------------------------------------------- #
# Metric 9b: late-event rate
# --------------------------------------------------------------------------- #
def metric_9b_late_rate(activity: pd.DataFrame, late_s: float = LATE_S) -> dict:
    lateness = activity["lateness_s"]
    late = lateness > late_s                      # NaN compares False
    n_known = int(lateness.notna().sum())
    values = {
        "accepted_rows": len(activity),
        "late_accepted": int(late.sum()),
        "late_rate": float(late.sum() / len(activity)) if len(activity) else np.nan,
        "rows_with_unknown_lateness": len(activity) - n_known,
        "lateness_p50_s": float(lateness.quantile(0.5)),
        "lateness_p99_s": float(lateness.quantile(0.99)),
        "late_by_event_type": (late.groupby(activity["event_type"]).mean()
                               if "event_type" in activity else None),
    }
    policy = {
        "denominator": "accepted activity rows",
        "definition": f"lateness_s = ingest_time_utc - event_time_utc > {late_s} s",
        "population": "activity only (the only source with an ingest_time); duplicates already "
                      "removed, so redelivered copies do not inflate the rate",
        "late_events": "kept in all other metrics; late is a flag, not a rejection (batch)",
        "nulls": "rows with null lateness are counted as not late and shown separately",
    }
    return {"values": values, "policy": policy}


# --------------------------------------------------------------------------- #
# Required: missing-token policy and its effect (on the canonical prompt turns)
# --------------------------------------------------------------------------- #
def token_policy_effect(canonical: pd.DataFrame) -> dict:
    t = canonical[canonical["activity_type"] == "prompt_turn"]
    rows = []
    for col in ("tokens_in", "tokens_out"):
        excl = t[col].mean()                       # null-excluded (our choice)
        zero = t[col].fillna(0).mean()             # nulls treated as zero
        rows.append({"column": col, "turns": len(t), "null_turns": int(t[col].isna().sum()),
                     "mean_null_excluded": excl, "mean_null_as_zero": zero,
                     "difference_pct": (zero - excl) / excl * 100 if excl else np.nan})
    no_cost = t["cost_usd"].isna()
    no_price = _has_flag(t["quality_flags"], "NO_PRICE")
    cost = {
        "turns": len(t),
        "turns_with_cost": int((~no_cost).sum()),
        "turns_without_cost": int(no_cost.sum()),
        "  of which no price (model has none)": int((no_cost & no_price).sum()),
        "  of which a null token count": int((no_cost & ~no_price).sum()),
        "total_cost_usd": float(t["cost_usd"].sum()),
    }
    return {"values": {"mean_tokens": pd.DataFrame(rows).set_index("column"), "cost_coverage": cost},
            "policy": {"choice": "missing token counts are NULL-EXCLUDED (never zero)",
                       "why": "a missing count is unknown, not zero; zero would understate "
                              "tokens and cost",
                       "cost": "cost_usd stays null for those turns and for models with no price"}}


# --------------------------------------------------------------------------- #
# Consistency: silver and canonical must tell the same story
# --------------------------------------------------------------------------- #
def cross_check_canonical(activity: pd.DataFrame, canonical: pd.DataFrame) -> dict:
    s = session_table(activity)
    lc = canonical[(canonical["activity_type"] == "lifecycle")
                   & canonical["activity_subtype"].isin(TERMINAL_TYPES)]
    silver_n = int(s["is_terminal"].sum())
    canon_n = int(lc["session_id"].nunique())
    return {"values": {"terminal_sessions_silver": silver_n, "terminal_sessions_canonical": canon_n,
                       "equal": silver_n == canon_n},
            "policy": {"purpose": "the metrics read silver (needs sequence_number, latency_ms); "
                                  "this proves the canonical table agrees"}}


# --------------------------------------------------------------------------- #
# Run everything + write the report
# --------------------------------------------------------------------------- #
def run_all(activity, canonical, rejects, received) -> dict:
    return {
        "1_sessions": metric_1_sessions(activity),
        "2_duration": metric_2_duration(activity),
        "8a_trace_completeness": metric_8a_trace_completeness(activity),
        "8b_correlation_coverage": metric_8b_correlation_coverage(canonical),
        "9a_rejected_rate": metric_9a_rejected_rate(rejects, received),
        "9b_late_rate": metric_9b_late_rate(activity),
        "token_policy": token_policy_effect(canonical),
        "check_canonical": cross_check_canonical(activity, canonical),
    }


def _md_table(df: pd.DataFrame) -> str:
    if not isinstance(df.index, pd.RangeIndex):
        df = df.reset_index()
    out = ["| " + " | ".join(map(str, df.columns)) + " |", "|" + "---|" * len(df.columns)]
    for _, r in df.iterrows():
        out.append("| " + " | ".join(f"{v:,.4f}" if isinstance(v, float) else str(v) for v in r) + " |")
    return "\n".join(out)


def _md_value(k, v) -> str:
    if isinstance(v, (pd.DataFrame,)):
        return f"\n**{k}**\n\n{_md_table(v)}\n"
    if isinstance(v, pd.Series):
        return f"\n**{k}**\n\n{_md_table(v.rename('value').to_frame())}\n"
    if isinstance(v, dict):
        return f"\n**{k}**\n\n" + "\n".join(_md_value(a, b) for a, b in v.items())
    if v is None:
        return ""
    if isinstance(v, (bool, np.bool_)):
        return f"- {k}: {bool(v)}"
    if isinstance(v, float):
        return f"- {k}: {v:,.4f}"
    return f"- {k}: {v:,}" if isinstance(v, (int, np.integer)) else f"- {k}: {v}"


def write_report(results: dict, path) -> None:
    """docs/metrics.md straight from the numbers, so text and notebook never disagree."""
    lines = ["# M1 metrics", "", "Generated by `kestrel_clean.metrics.write_report`. "
             "Every value is shown with the policy behind it.", ""]
    for name, r in results.items():
        lines += [f"## {name}", "", "**Values**", ""]
        lines += [_md_value(k, v) for k, v in r["values"].items()]
        lines += ["", "**Policy**", ""] + [f"- **{k}**: {v}" for k, v in r["policy"].items()] + [""]
    from pathlib import Path
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("\n".join(lines), encoding="utf-8")
