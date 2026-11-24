"""The four aggregate tables, rebuilt on every load (delete the load's dates, then insert).

Three are SQL over the facts and run inside the database. data_quality_metrics also needs
the accepted reference rows (tenants, agents, ...), which are in no fact table, so it is
counted in pandas from the silver tables and the rejected-record fact.
"""
import pandas as pd

from .facts import keys_of

SQL = {
    'agent_daily_behaviour': """
        SELECT date_key, agent_id, release_version,
               sum(sessions) AS session_count, sum(calls) AS tool_call_count,
               sum(known) AS known_policy_tool_call_count, sum(violations) AS violation_count,
               sum(flows) AS network_flow_count, sum(egress) AS egress_violation_count
        FROM (
            SELECT date_key, agent_id, release_version, count(*) AS sessions,
                   0 AS calls, 0 AS known, 0 AS violations, 0 AS flows, 0 AS egress
            FROM fact_session GROUP BY 1, 2, 3
            UNION ALL
            SELECT date_key, agent_id, release_version, 0, count(*), count(is_policy_violation),
                   count(*) FILTER (WHERE is_policy_violation), 0, 0
            FROM fact_tool_call GROUP BY 1, 2, 3
            UNION ALL
            SELECT date_key, agent_id, release_version, 0, 0, 0, 0, count(*),
                   count(*) FILTER (WHERE is_egress_violation)
            FROM fact_network_flow GROUP BY 1, 2, 3
        ) per_fact
        GROUP BY 1, 2, 3""",

    'tenant_risk_metrics': """
        WITH violating AS (
            SELECT session_id FROM fact_tool_call WHERE is_policy_violation
            UNION SELECT session_id FROM fact_network_flow WHERE is_egress_violation)
        SELECT s.date_key, s.tenant_id, count(*) AS session_count,
               count(v.session_id) AS violating_session_count
        FROM fact_session s LEFT JOIN violating v USING (session_id)
        GROUP BY 1, 2""",

    'policy_violation_metrics': """
        SELECT date_key, sandbox_profile_id, policy_version,
               sum(calls) AS tool_call_count, sum(violations) AS violation_count,
               sum(flows) AS network_flow_count, sum(egress) AS egress_violation_count
        FROM (
            SELECT date_key, sandbox_profile_id, policy_version_applied AS policy_version,
                   count(*) AS calls, count(*) FILTER (WHERE is_policy_violation) AS violations,
                   0 AS flows, 0 AS egress
            FROM fact_tool_call WHERE policy_version_applied IS NOT NULL GROUP BY 1, 2, 3
            UNION ALL
            SELECT date_key, sandbox_profile_id, policy_version_applied, 0, 0, count(*),
                   count(*) FILTER (WHERE is_egress_violation)
            FROM fact_network_flow WHERE policy_version_applied IS NOT NULL GROUP BY 1, 2, 3
        ) per_fact
        GROUP BY 1, 2, 3""",
}

# silver table -> (time column, event type) for counting accepted records per day
ACCEPTED = {
    'activity': ('event_time_utc', None),            # None: the record's own event_type
    'network_flows': ('flow_time_utc', 'network_flow'),
    'sandbox_audit': ('event_time_utc', 'sandbox_decision'),
    'siem_alerts': ('detected_at_utc', 'siem_alert'),
    'tenants': (None, 'reference'), 'agents': (None, 'reference'), 'tools': (None, 'reference'),
    'model_pricing': (None, 'reference'), 'policies': (None, 'reference'),
}


def data_quality_metrics(silver, rejected, source_ids):
    """Per day, raw file and event type: records received, rejected, and accepted-but-late."""
    accepted = []
    for table, (time_column, event_type) in ACCEPTED.items():
        frame = silver[table]
        accepted.append(pd.DataFrame({
            'date_key': keys_of(frame[time_column])[0] if time_column else 0,
            'source_file_id': frame.source_file.map(source_ids),
            'event_type': frame.event_type if event_type is None else event_type,
            'received': 1, 'rejected': 0,
            'late': frame.is_late.astype(int) if table == 'activity' else 0}))
    rejected = rejected[['date_key', 'source_file_id', 'event_type']].assign(received=1, rejected=1, late=0)
    counts = (pd.concat([*accepted, rejected], ignore_index=True)
              .groupby(['date_key', 'source_file_id', 'event_type'], as_index=False).sum())
    return counts.rename(columns={'received': 'received_count', 'rejected': 'rejected_count', 'late': 'late_count'})
