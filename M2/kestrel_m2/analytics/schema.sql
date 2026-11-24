-- Task 5: one table per Spark result. Grain first, then the natural key (config.ANALYTICS_KEYS).
-- Written by analytics/run.py in ONE transaction: each table is emptied, then the new result is
-- inserted with the warehouse's write_table (Pandera check from this definition, then INSERT).
-- A result is a snapshot of the warehouse, so running the analytics twice gives the same tables.

-- A1 · one row per (day, agent version): sessions started that day and their tool calls.
CREATE TABLE IF NOT EXISTS analytics_a01_daily_sessions_violations (
    date_key        integer NOT NULL,
    day             date NOT NULL,
    agent_id        text NOT NULL,
    release_version text NOT NULL,
    agent_name      text,
    sessions        bigint NOT NULL,
    tool_calls      bigint NOT NULL,
    tool_calls_known_policy bigint NOT NULL,   -- calls whose agent has a known policy (W13)
    policy_violations bigint NOT NULL,
    policy_violation_rate double precision,    -- violations / calls with a known policy
    PRIMARY KEY (date_key, agent_id, release_version)
);

-- A2 · one row per (agent type, hour band of the session's start).
CREATE TABLE IF NOT EXISTS analytics_a02_duration_by_agent_type_hour (
    agent_type     text NOT NULL,
    hour_band      text NOT NULL,
    sessions       bigint NOT NULL,            -- terminal sessions with a duration
    p50_duration_s double precision,
    p95_duration_s double precision,
    PRIMARY KEY (agent_type, hour_band)
);

-- A3 · one row per (agent version, tenant): prompt turns.
CREATE TABLE IF NOT EXISTS analytics_a03_tokens_cost_turns (
    agent_id          text NOT NULL,
    release_version   text NOT NULL,
    tenant_id         text NOT NULL,
    sessions          bigint NOT NULL,
    turns             bigint NOT NULL,
    turns_per_session double precision,
    tokens_in_avg     double precision,
    tokens_in_p50     double precision,
    tokens_in_p95     double precision,
    tokens_out_avg    double precision,         -- missing counts excluded (X6)
    tokens_out_p50    double precision,
    tokens_out_p95    double precision,
    turns_missing_tokens_out bigint NOT NULL,
    cost_usd          double precision,         -- price effective at turn time
    cost_per_turn_avg double precision,
    turns_without_cost bigint NOT NULL,
    PRIMARY KEY (agent_id, release_version, tenant_id)
);

-- A4 · one row per violation of a session, in time order (window function: row_number, lag).
CREATE TABLE IF NOT EXISTS analytics_a04_escalation_chain (
    session_id       text NOT NULL,
    step             integer NOT NULL,          -- 1 = the session's first violation
    event_time_utc   timestamptz NOT NULL,
    violation_kind   text NOT NULL,             -- tool_policy / egress / sandbox_deny
    detail           text,                      -- tool, destination host, or denied action
    source_record_id text NOT NULL,
    previous_kind    text,
    seconds_since_previous double precision,
    seconds_since_first    double precision,
    PRIMARY KEY (session_id, step)
);

-- A5 · one row per activity event type.
CREATE TABLE IF NOT EXISTS analytics_a05_quality_by_event_type (
    event_type    text PRIMARY KEY,
    accepted      bigint NOT NULL,
    late          bigint NOT NULL,              -- lateness > 10 s
    late_rate     double precision,             -- late / accepted
    rejected      bigint NOT NULL,
    rejected_rate double precision,             -- rejected / (accepted + rejected)
    events_in_terminal_sessions bigint NOT NULL,
    trace_complete_rate double precision        -- of those events, the share in a trace-complete session
);

-- A6 · the five agents with the highest p95 duration (at least A06_MIN_SESSIONS terminal sessions).
CREATE TABLE IF NOT EXISTS analytics_a06_top_agents_p95 (
    rank              integer NOT NULL,
    agent_id          text PRIMARY KEY,
    agent_name        text,
    terminal_sessions bigint NOT NULL,
    p50_duration_s    double precision,
    p95_duration_s    double precision
);

-- A7 · one row per tool category.
CREATE TABLE IF NOT EXISTS analytics_a07_tool_category_rates (
    category      text PRIMARY KEY,
    attempts      bigint NOT NULL,
    failures      bigint NOT NULL,              -- failure or timeout
    denials       bigint NOT NULL,
    failure_rate  double precision,
    denial_rate   double precision,
    failure_rank  integer NOT NULL,
    denial_rank   integer NOT NULL
);

-- A8 · one row per (agent version, week) with its violation rate and the change from the week before.
CREATE TABLE IF NOT EXISTS analytics_a08_week_over_week_violations (
    agent_id        text NOT NULL,
    release_version text NOT NULL,
    week_start      date NOT NULL,              -- Monday, UTC
    tool_calls_known_policy bigint NOT NULL,
    policy_violations bigint NOT NULL,
    violation_rate  double precision,
    previous_rate   double precision,
    rate_increase   double precision,
    increase_rank   integer,                    -- null: one of the two weeks has too few calls
    PRIMARY KEY (agent_id, release_version, week_start)
);

-- A9 · the sessions with the most tool attempts before their terminal event (retries count).
CREATE TABLE IF NOT EXISTS analytics_a09_attempts_before_terminal (
    rank            integer NOT NULL,
    session_id      text PRIMARY KEY,
    tenant_id       text,
    agent_id        text,
    release_version text,
    terminal_status text,
    attempts_before_terminal bigint NOT NULL,
    retries_before_terminal  bigint NOT NULL
);

-- A10 · detection rules scored against incident_labels.csv, per (tenant, agent type); 'ALL' = overall.
CREATE TABLE IF NOT EXISTS analytics_a10_detection_by_tenant_agent_type (
    tenant_id         text NOT NULL,
    agent_type        text NOT NULL,
    labelled_sessions bigint NOT NULL,
    actual_rogue      bigint NOT NULL,
    flagged           bigint NOT NULL,
    true_positive     bigint NOT NULL,
    false_positive    bigint NOT NULL,
    false_negative    bigint NOT NULL,
    precision_score   double precision,          -- true positives / flagged
    recall_score      double precision,          -- true positives / actual rogue
    PRIMARY KEY (tenant_id, agent_type)
);

-- The eleven required metrics, each with the policy behind it, next to M1's value where M1 has one.
CREATE TABLE IF NOT EXISTS analytics_metrics (
    metric_no   integer NOT NULL,
    metric      text NOT NULL,
    value       double precision,
    unit        text,
    denominator text,
    population  text,
    late_policy text,
    null_policy text,
    m1_value    double precision,
    note        text,
    PRIMARY KEY (metric_no, metric)
);
