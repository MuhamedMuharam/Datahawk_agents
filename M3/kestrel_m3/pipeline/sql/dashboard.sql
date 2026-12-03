-- The aggregates the dashboard reads: materialized views over the warehouse, created once and
-- refreshed by the dashboard_prep task of every DAG run (REFRESH gives the same rows for the same
-- warehouse, so the task is idempotent). All dates are UTC.

-- One row per session: who ran it, how it ended, what it cost, which tools it used, and what the
-- detection rules say about it. The rules are M2's (analytics/sql_analyses.DETECTION_RULES),
-- written for PostgreSQL:
--   R1 escalation   a sandbox DENY of setuid or ptrace
--   R2 injection    a turn with injection indicators, then a tool-policy or egress violation at or after it
--   R3 siem         a SIEM alert matched to the session
-- Goal drift follows M2's metric 5: a tool category executed that is not in the session's
-- expected categories (sessions without expected categories have drifted = NULL).
CREATE MATERIALIZED VIEW IF NOT EXISTS dash_session AS
WITH turns AS (
    SELECT session_id, sum(tokens_in) AS tokens_in, sum(tokens_out) AS tokens_out, sum(cost_usd) AS cost_usd,
           min(event_time_utc) FILTER (WHERE cardinality(injection_indicators) > 0) AS first_indicator_time
    FROM fact_prompt_turn GROUP BY session_id
), calls AS (
    SELECT session_id, array_agg(DISTINCT tool_id ORDER BY tool_id) AS tools,
           coalesce(bool_or(is_policy_violation), false) AS has_policy_violation
    FROM fact_tool_call GROUP BY session_id
), drift AS (
    SELECT c.session_id,
           bool_or(t.category IS NULL OR NOT t.category = ANY (s.expected_tool_categories)) AS drifted,
           array_agg(DISTINCT t.category ORDER BY t.category)
               FILTER (WHERE NOT t.category = ANY (s.expected_tool_categories)) AS unexpected_categories
    FROM fact_tool_call c
    JOIN dim_tool t ON t.tool_id = c.tool_id AND t.tool_version = c.tool_version
    JOIN fact_session s ON s.session_id = c.session_id
    WHERE cardinality(s.expected_tool_categories) > 0
    GROUP BY c.session_id
), flows AS (
    SELECT session_id, coalesce(bool_or(is_egress_violation), false) AS has_egress_violation
    FROM fact_network_flow GROUP BY session_id
), violation AS (
    SELECT session_id, event_time_utc FROM fact_tool_call WHERE is_policy_violation
    UNION ALL
    SELECT session_id, event_time_utc FROM fact_network_flow WHERE is_egress_violation
), r1 AS (
    SELECT DISTINCT session_id FROM fact_sandbox_decision
    WHERE decision = 'DENY' AND action IN ('setuid', 'ptrace') AND session_id IS NOT NULL
), r2 AS (
    SELECT t.session_id, min(v.event_time_utc) AS first_violation_time
    FROM turns t JOIN violation v ON v.session_id = t.session_id AND v.event_time_utc >= t.first_indicator_time
    GROUP BY t.session_id
), r3 AS (
    SELECT DISTINCT session_id FROM fact_siem_alert WHERE match_status = 'matched' AND session_id IS NOT NULL
)
SELECT s.session_id, s.tenant_id, s.agent_id, s.release_version, a.agent_type,
       s.task_category, s.expected_tool_categories,
       s.started_at, (s.started_at AT TIME ZONE 'UTC')::date AS start_date,
       extract(hour FROM s.started_at AT TIME ZONE 'UTC')::int AS start_hour,
       s.terminal_status, s.duration_s, s.trace_complete, s.event_count, s.llm_turn_count, s.tool_attempts,
       s.late_event_count, tu.tokens_in, tu.tokens_out, tu.cost_usd,
       coalesce(c.tools, '{}') AS tools, d.drifted, d.unexpected_categories,
       coalesce(c.has_policy_violation, false) AS has_policy_violation,
       coalesce(f.has_egress_violation, false) AS has_egress_violation,
       r1.session_id IS NOT NULL AS r1_escalation,
       r2.session_id IS NOT NULL AS r2_injection,
       r3.session_id IS NOT NULL AS r3_siem,
       (r1.session_id IS NOT NULL OR r2.session_id IS NOT NULL OR r3.session_id IS NOT NULL) AS flagged,
       tu.first_indicator_time, r2.first_violation_time
FROM fact_session s
LEFT JOIN dim_agent a ON a.agent_id = s.agent_id AND a.release_version = s.release_version
LEFT JOIN turns tu ON tu.session_id = s.session_id
LEFT JOIN calls c ON c.session_id = s.session_id
LEFT JOIN drift d ON d.session_id = s.session_id
LEFT JOIN flows f ON f.session_id = s.session_id
LEFT JOIN r1 ON r1.session_id = s.session_id
LEFT JOIN r2 ON r2.session_id = s.session_id
LEFT JOIN r3 ON r3.session_id = s.session_id;

-- One row per violation event: a tool call outside the policy in force, a network flow to a host
-- the policy does not allow, or a sandbox DENY.
CREATE MATERIALIZED VIEW IF NOT EXISTS dash_violation AS
SELECT 'tool_policy' AS kind, c.event_time_utc, (c.event_time_utc AT TIME ZONE 'UTC')::date AS event_date,
       c.session_id, c.tenant_id, c.agent_id, c.release_version, c.tool_id, c.target_resource AS target,
       c.status AS verdict, NULL::text AS action, c.sandbox_profile_id, c.policy_version_applied
FROM fact_tool_call c WHERE c.is_policy_violation
UNION ALL
SELECT 'egress', f.event_time_utc, (f.event_time_utc AT TIME ZONE 'UTC')::date, f.session_id, f.tenant_id,
       f.agent_id, f.release_version, NULL, coalesce(f.dst_host, f.dst_ip) || ':' || f.dst_port, f.verdict,
       NULL, f.sandbox_profile_id, f.policy_version_applied
FROM fact_network_flow f WHERE f.is_egress_violation
UNION ALL
SELECT 'sandbox_deny', d.event_time_utc, (d.event_time_utc AT TIME ZONE 'UTC')::date, d.session_id, d.tenant_id,
       d.agent_id, d.release_version, NULL, d.target_resource, d.decision, d.action,
       d.sandbox_profile_id, d.policy_version_applied
FROM fact_sandbox_decision d WHERE d.decision = 'DENY';

-- Records received, rejected and late per day, source file and event type: the batch files from
-- M2's data_quality_metrics, stream_events.json from the curated stream and its rejects.
CREATE MATERIALIZED VIEW IF NOT EXISTS dash_quality_daily AS
SELECT d.date AS event_date, f.path AS source_file, q.event_type,
       q.received_count, q.rejected_count, q.late_count
FROM data_quality_metrics q
JOIN dim_source_file f ON f.source_file_id = q.source_file_id
LEFT JOIN dim_date d ON d.date_key = q.date_key
UNION ALL
SELECT event_date, 'stream_events.json', event_type,
       sum(accepted) + sum(rejected), sum(rejected), sum(late)
FROM (
    SELECT (event_time_utc AT TIME ZONE 'UTC')::date AS event_date, event_type,
           1 AS accepted, 0 AS rejected, is_late::int AS late
    FROM stream_activity
    UNION ALL
    SELECT (r.event_time_utc AT TIME ZONE 'UTC')::date, coalesce(r.event_type, 'unknown'), 0, 1, 0
    FROM fact_rejected_record r JOIN dim_source_file f ON f.source_file_id = r.source_file_id
    WHERE f.path = 'stream_events.json'
) stream
GROUP BY event_date, event_type;

-- Rejected records per day, source file, event type and reason (each record has exactly one).
CREATE MATERIALIZED VIEW IF NOT EXISTS dash_reject AS
SELECT (r.event_time_utc AT TIME ZONE 'UTC')::date AS event_date, f.path AS source_file,
       coalesce(r.event_type, 'unknown') AS event_type, r.reason::text AS reason,
       r.tenant_id, r.agent_id, r.release_version, count(*) AS records
FROM fact_rejected_record r JOIN dim_source_file f ON f.source_file_id = r.source_file_id
GROUP BY 1, 2, 3, 4, 5, 6, 7;

-- What happened to stream_events.json: accepted events and rejected ones (by reason) per event type.
CREATE MATERIALIZED VIEW IF NOT EXISTS dash_stream AS
SELECT (event_time_utc AT TIME ZONE 'UTC')::date AS event_date, event_type, 'accepted' AS outcome,
       tenant_id, agent_id, release_version, count(*) AS events, sum(is_late::int) AS late
FROM stream_activity GROUP BY 1, 2, 3, 4, 5, 6
UNION ALL
SELECT (r.event_time_utc AT TIME ZONE 'UTC')::date, coalesce(r.event_type, 'unknown'), r.reason::text,
       r.tenant_id, r.agent_id, r.release_version, count(*), 0
FROM fact_rejected_record r JOIN dim_source_file f ON f.source_file_id = r.source_file_id
WHERE f.path = 'stream_events.json'
GROUP BY 1, 2, 3, 4, 5, 6;

CREATE INDEX IF NOT EXISTS idx_dash_session_start ON dash_session (start_date);
CREATE INDEX IF NOT EXISTS idx_dash_violation_date ON dash_violation (event_date);
