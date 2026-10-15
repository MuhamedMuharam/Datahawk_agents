"""Phase 5: the four Milestone 1 metrics, computed in pandas over the curated tables.

Not built yet. Each function will return the value(s) together with the policy behind
them (denominator, population filter, late-event policy, null policy).
"""

from __future__ import annotations

import pandas as pd


def session_volume(canonical: pd.DataFrame) -> pd.DataFrame:
    """Metric 1: distinct sessions with a terminal event; success and error rate."""
    raise NotImplementedError("phase 5")


def session_duration(canonical: pd.DataFrame) -> pd.DataFrame:
    """Metric 2: p50 / p95 of terminal event_time - session.start event_time (linear interpolation)."""
    raise NotImplementedError("phase 5")


def trace_completeness_and_coverage(canonical: pd.DataFrame, correlation: pd.DataFrame) -> pd.DataFrame:
    """Metric 8: complete traces / terminal sessions; SIEM alerts matched to a session / all alerts."""
    raise NotImplementedError("phase 5")


def rejected_and_late(reconciliation: pd.DataFrame, canonical: pd.DataFrame) -> pd.DataFrame:
    """Metric 9: rejected / received; late accepted / accepted (late = lateness > 10 s)."""
    raise NotImplementedError("phase 5")
