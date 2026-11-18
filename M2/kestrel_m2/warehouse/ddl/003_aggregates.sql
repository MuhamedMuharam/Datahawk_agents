-- Daily replacement partitions; metrics and their population policies arrive in Phase 2/6.
CREATE TABLE IF NOT EXISTS agent_daily_behaviour (
    date_key integer NOT NULL REFERENCES dim_date,
    agent_id text NOT NULL,
    release_version text NOT NULL,
    session_count bigint NOT NULL CHECK (session_count >= 0),
    violation_count bigint NOT NULL CHECK (violation_count >= 0),
    PRIMARY KEY (date_key, agent_id, release_version),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version)
);
CREATE TABLE IF NOT EXISTS tenant_risk_metrics (
    date_key integer NOT NULL REFERENCES dim_date,
    tenant_id text NOT NULL REFERENCES dim_tenant,
    session_count bigint NOT NULL CHECK (session_count >= 0),
    violating_session_count bigint NOT NULL CHECK (violating_session_count >= 0),
    PRIMARY KEY (date_key, tenant_id)
);
CREATE TABLE IF NOT EXISTS policy_violation_metrics (
    date_key integer NOT NULL REFERENCES dim_date,
    sandbox_profile_id text NOT NULL,
    policy_version integer NOT NULL,
    tool_call_count bigint NOT NULL CHECK (tool_call_count >= 0),
    violation_count bigint NOT NULL CHECK (violation_count >= 0),
    PRIMARY KEY (date_key, sandbox_profile_id, policy_version),
    FOREIGN KEY (sandbox_profile_id, policy_version) REFERENCES dim_policy
);
CREATE TABLE IF NOT EXISTS data_quality_metrics (
    date_key integer NOT NULL REFERENCES dim_date,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    event_type text NOT NULL,
    received_count bigint NOT NULL CHECK (received_count >= 0),
    rejected_count bigint NOT NULL CHECK (rejected_count >= 0),
    late_count bigint NOT NULL CHECK (late_count >= 0),
    PRIMARY KEY (date_key, source_file_id, event_type)
);
