"""SQL aggregates at the declared date/entity grains; no labels enter these queries."""
import pandas as pd

from .frames import typed_frame

QUERIES = {
    'agent_daily_behaviour': """
        WITH events AS (
            SELECT date_key, agent_id, release_version, count(*) AS session_count,
                   0::bigint AS tool_call_count, 0::bigint AS known_policy_tool_call_count,
                   0::bigint AS violation_count, 0::bigint AS network_flow_count,
                   0::bigint AS egress_violation_count
            FROM fact_session GROUP BY 1,2,3
            UNION ALL
            SELECT date_key, agent_id, release_version, 0, count(*), count(is_policy_violation),
                   count(*) FILTER (WHERE is_policy_violation), 0, 0
            FROM fact_tool_call GROUP BY 1,2,3
            UNION ALL
            SELECT date_key, agent_id, release_version, 0, 0, 0, 0, count(*),
                   count(*) FILTER (WHERE is_egress_violation)
            FROM fact_network_flow GROUP BY 1,2,3
        )
        SELECT date_key, agent_id, release_version,
               sum(session_count) AS session_count, sum(tool_call_count) AS tool_call_count,
               sum(known_policy_tool_call_count) AS known_policy_tool_call_count,
               sum(violation_count) AS violation_count, sum(network_flow_count) AS network_flow_count,
               sum(egress_violation_count) AS egress_violation_count
        FROM events GROUP BY 1,2,3""",
    'tenant_risk_metrics': """
        WITH violating AS (
            SELECT session_id FROM fact_tool_call WHERE is_policy_violation
            UNION SELECT session_id FROM fact_network_flow WHERE is_egress_violation
        )
        SELECT s.date_key, s.tenant_id, count(*) AS session_count,
               count(v.session_id) AS violating_session_count
        FROM fact_session s LEFT JOIN violating v USING (session_id)
        GROUP BY 1,2""",
    'policy_violation_metrics': """
        WITH events AS (
            SELECT date_key, sandbox_profile_id, policy_version_applied AS policy_version,
                   count(*) AS tool_call_count,
                   count(*) FILTER (WHERE is_policy_violation) AS violation_count,
                   0::bigint AS network_flow_count, 0::bigint AS egress_violation_count
            FROM fact_tool_call WHERE policy_version_applied IS NOT NULL GROUP BY 1,2,3
            UNION ALL
            SELECT date_key, sandbox_profile_id, policy_version_applied, 0, 0, count(*),
                   count(*) FILTER (WHERE is_egress_violation)
            FROM fact_network_flow WHERE policy_version_applied IS NOT NULL GROUP BY 1,2,3
        )
        SELECT date_key, sandbox_profile_id, policy_version,
               sum(tool_call_count) AS tool_call_count, sum(violation_count) AS violation_count,
               sum(network_flow_count) AS network_flow_count,
               sum(egress_violation_count) AS egress_violation_count
        FROM events GROUP BY 1,2,3""",
    'data_quality_metrics': """
        WITH intake AS (
            SELECT date_key, source_file_id, event_type, count(*) AS received_count,
                   0::bigint AS rejected_count, count(*) FILTER (WHERE is_late) AS late_count
            FROM pg_temp.accepted_quality GROUP BY 1,2,3
            UNION ALL
            SELECT date_key, source_file_id, event_type, count(*), count(*), 0
            FROM fact_rejected_record GROUP BY 1,2,3
        )
        SELECT date_key, source_file_id, event_type, sum(received_count) AS received_count,
               sum(rejected_count) AS rejected_count, sum(late_count) AS late_count
        FROM intake GROUP BY 1,2,3""",
}


def build_aggregates(connection):
    return {name: typed_frame(name, pd.read_sql_query(query, connection))
            for name, query in QUERIES.items()}
