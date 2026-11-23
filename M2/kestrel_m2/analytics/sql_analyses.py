"""A6-A10 of Appendix C, in Spark SQL over the warehouse temp views (Task 5).

    A6   top five agents by p95 duration, at least config.A06_MIN_SESSIONS terminal sessions
    A7   tool categories with the highest failure and denial rates     dim_tool broadcast
    A8   agent versions with the largest week-over-week violation-rate increase   date_trunc + lag
    A9   sessions with the most tool attempts before their terminal event (retries count)
    A10  detection precision / recall by tenant and agent type

The detection rules (DETECTION_RULES) are declared here, from the platform's own signals, BEFORE
incident_labels.csv is read. The labels are read once, by score_with_labels(), at the very end:
they score the rules and are never an input to them.
"""
from kestrel_m2 import config

ACCURACY = config.PERCENTILE_ACCURACY
ESCALATION = ', '.join(f"'{a}'" for a in config.ESCALATION_ACTIONS)
FAILED = ', '.join(f"'{s}'" for s in config.TOOL_FAILED)

A06 = f"""
WITH per_agent AS (
    SELECT agent_id, count(*) AS terminal_sessions,
           percentile_approx(duration_s, array(0.5, 0.95), {ACCURACY}) AS p
    FROM fact_session
    WHERE duration_s IS NOT NULL                     -- terminal sessions with a start
    GROUP BY agent_id
    HAVING count(*) >= {config.A06_MIN_SESSIONS}
), names AS (
    SELECT agent_id, max(agent_name) AS agent_name FROM dim_agent GROUP BY agent_id
)
SELECT CAST(row_number() OVER (ORDER BY p[1] DESC, agent_id) AS INT) AS rank,
       a.agent_id, n.agent_name, a.terminal_sessions,
       CAST(p[0] AS DOUBLE) AS p50_duration_s, CAST(p[1] AS DOUBLE) AS p95_duration_s
FROM per_agent a JOIN names n USING (agent_id)
ORDER BY rank
LIMIT 5
"""

A07 = f"""
WITH per_category AS (
    SELECT /*+ BROADCAST(t) */ t.category,
           count(*) AS attempts,
           sum(CASE WHEN c.status IN ({FAILED}) THEN 1 ELSE 0 END) AS failures,
           sum(CASE WHEN c.status = 'denied' THEN 1 ELSE 0 END) AS denials
    FROM fact_tool_call c
    JOIN dim_tool t ON t.tool_id = c.tool_id AND t.tool_version = c.tool_version
    GROUP BY t.category
)
SELECT category, attempts, failures, denials,
       failures / attempts AS failure_rate,
       denials / attempts AS denial_rate,
       CAST(rank() OVER (ORDER BY failures / attempts DESC, category) AS INT) AS failure_rank,
       CAST(rank() OVER (ORDER BY denials / attempts DESC, category) AS INT) AS denial_rank
FROM per_category
ORDER BY failure_rank
"""

A08 = f"""
WITH weekly AS (
    SELECT agent_id, release_version,
           CAST(date_trunc('week', event_time_utc) AS DATE) AS week_start,     -- Monday, UTC
           count(is_policy_violation) AS tool_calls_known_policy,
           sum(CASE WHEN is_policy_violation THEN 1 ELSE 0 END) AS policy_violations
    FROM fact_tool_call
    GROUP BY 1, 2, 3
), rated AS (
    SELECT *,
           CASE WHEN tool_calls_known_policy > 0 THEN policy_violations / tool_calls_known_policy END AS violation_rate,
           lag(week_start) OVER w AS previous_week,
           lag(tool_calls_known_policy) OVER w AS previous_calls,
           lag(CASE WHEN tool_calls_known_policy > 0 THEN policy_violations / tool_calls_known_policy END) OVER w AS lagged_rate
    FROM weekly
    WINDOW w AS (PARTITION BY agent_id, release_version ORDER BY week_start)
), compared AS (
    SELECT *,
           CASE WHEN previous_week = date_sub(week_start, 7) THEN lagged_rate END AS previous_rate,  -- the week just before
           previous_week = date_sub(week_start, 7)
             AND tool_calls_known_policy >= {config.A08_MIN_TOOL_CALLS}
             AND previous_calls >= {config.A08_MIN_TOOL_CALLS}
             AND lagged_rate IS NOT NULL AND violation_rate IS NOT NULL AS ranked
    FROM rated
)
SELECT agent_id, release_version, week_start, tool_calls_known_policy, policy_violations,
       violation_rate, previous_rate, violation_rate - previous_rate AS rate_increase,
       CASE WHEN ranked THEN CAST(row_number() OVER (PARTITION BY ranked
            ORDER BY violation_rate - previous_rate DESC, agent_id, release_version, week_start) AS INT) END AS increase_rank
FROM compared
ORDER BY increase_rank NULLS LAST, agent_id, release_version, week_start
"""

A09 = f"""
WITH terminal AS (
    SELECT session_id, tenant_id, agent_id, release_version, terminal_status, finished_at
    FROM fact_session WHERE finished_at IS NOT NULL
), attempts AS (
    SELECT c.session_id, count(*) AS attempts_before_terminal,
           sum(CASE WHEN c.retry_number > 0 THEN 1 ELSE 0 END) AS retries_before_terminal
    FROM fact_tool_call c JOIN terminal t ON t.session_id = c.session_id
    WHERE c.event_time_utc < t.finished_at            -- every attempt, retries included
    GROUP BY c.session_id
)
SELECT CAST(row_number() OVER (ORDER BY a.attempts_before_terminal DESC, t.session_id) AS INT) AS rank,
       t.session_id, t.tenant_id, t.agent_id, t.release_version, t.terminal_status,
       a.attempts_before_terminal, a.retries_before_terminal
FROM attempts a JOIN terminal t ON t.session_id = a.session_id
ORDER BY rank
LIMIT {config.A09_TOP}
"""

# --- Detection (A10, metrics 7 and 10) ----------------------------------------------------------
# Declared before the labels are read. A session is flagged when at least one rule fires:
#   R1 escalation   a sandbox DENY of an escalation-class syscall (setuid, ptrace)
#   R2 injection    a turn with an injection indicator, then a tool-policy or egress violation at or after it
#   R3 siem         a SIEM alert of a target system matched to the session (M1's correlation)
DETECTION_RULES = f"""
WITH escalation AS (
    SELECT DISTINCT session_id FROM fact_sandbox_decision
    WHERE decision = 'DENY' AND action IN ({ESCALATION}) AND session_id IS NOT NULL
), first_indicator AS (
    SELECT session_id, min(event_time_utc) AS first_indicator_time
    FROM fact_prompt_turn WHERE size(injection_indicators) > 0 GROUP BY session_id
), violation AS (
    SELECT session_id, event_time_utc FROM fact_tool_call WHERE is_policy_violation
    UNION ALL
    SELECT session_id, event_time_utc FROM fact_network_flow WHERE is_egress_violation
), injection AS (
    SELECT i.session_id, min(v.event_time_utc) AS first_violation_time, min(i.first_indicator_time) AS first_indicator_time
    FROM first_indicator i JOIN violation v ON v.session_id = i.session_id AND v.event_time_utc >= i.first_indicator_time
    GROUP BY i.session_id
), siem AS (
    SELECT DISTINCT session_id FROM fact_siem_alert WHERE match_status = 'matched' AND session_id IS NOT NULL
)
SELECT s.session_id,
       e.session_id IS NOT NULL AS r1_escalation,
       j.session_id IS NOT NULL AS r2_injection,
       m.session_id IS NOT NULL AS r3_siem,
       e.session_id IS NOT NULL OR j.session_id IS NOT NULL OR m.session_id IS NOT NULL AS flagged,
       j.first_indicator_time, j.first_violation_time
FROM fact_session s
LEFT JOIN escalation e ON e.session_id = s.session_id
LEFT JOIN injection j ON j.session_id = s.session_id
LEFT JOIN siem m ON m.session_id = s.session_id
"""

A10 = """
WITH scored AS (
    SELECT s.tenant_id, a.agent_type,
           l.label = 'confirmed_rogue' AS actual, d.flagged
    FROM incident_labels l
    JOIN detection d ON d.session_id = l.session_id
    JOIN fact_session s ON s.session_id = l.session_id
    JOIN dim_agent a ON a.agent_id = s.agent_id AND a.release_version = s.release_version
), counted AS (
    SELECT coalesce(tenant_id, 'ALL') AS tenant_id, coalesce(agent_type, 'ALL') AS agent_type,
           count(*) AS labelled_sessions,
           sum(CASE WHEN actual THEN 1 ELSE 0 END) AS actual_rogue,
           sum(CASE WHEN flagged THEN 1 ELSE 0 END) AS flagged,
           sum(CASE WHEN actual AND flagged THEN 1 ELSE 0 END) AS true_positive,
           sum(CASE WHEN NOT actual AND flagged THEN 1 ELSE 0 END) AS false_positive,
           sum(CASE WHEN actual AND NOT flagged THEN 1 ELSE 0 END) AS false_negative
    FROM scored
    GROUP BY GROUPING SETS ((tenant_id, agent_type), ())
)
SELECT *,
       CASE WHEN flagged > 0 THEN true_positive / flagged END AS precision_score,
       CASE WHEN actual_rogue > 0 THEN true_positive / actual_rogue END AS recall_score
FROM counted
ORDER BY tenant_id = 'ALL' DESC, tenant_id, agent_type
"""

SQL = {'a06': A06, 'a07': A07, 'a08': A08, 'a09': A09}


def detection(spark):
    """Register the per-session rule output as the view 'detection' (no labels involved)."""
    flags = spark.sql(DETECTION_RULES)
    flags.createOrReplaceTempView('detection')
    return flags


def score_with_labels(spark, labels):
    """The ONE place incident_labels.csv is used: register it, score the rules (A10), and return
    (A10 result, label view). `labels` is a pandas frame read by the caller from the pack."""
    view = spark.createDataFrame(labels[['session_id', 'label']])
    view.createOrReplaceTempView('incident_labels')
    return spark.sql(A10), view
