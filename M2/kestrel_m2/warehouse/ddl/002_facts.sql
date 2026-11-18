-- Keys and source pointers agreed in Phase 0; loaders belong to Phase 2.

CREATE TABLE IF NOT EXISTS fact_session (
    session_id text PRIMARY KEY,
    started_at timestamptz,
    finished_at timestamptz,
    duration_s double precision CHECK (duration_s >= 0),
    terminal_status text,
    task_id text,
    task_description text,
    expected_tool_categories text[],
    tool_attempts bigint CHECK (tool_attempts >= 0),
    tenant_id text REFERENCES dim_tenant,
    agent_id text,
    release_version text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    event_time_utc timestamptz,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_record_id text NOT NULL,
    source_line bigint NOT NULL CHECK (source_line > 0),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version),
    FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);

CREATE TABLE IF NOT EXISTS fact_prompt_turn (
    event_id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES fact_session,
    turn_index integer,
    model_id text,
    tokens_in bigint CHECK (tokens_in >= 0),
    tokens_out bigint CHECK (tokens_out >= 0),
    cost_usd numeric CHECK (cost_usd >= 0),
    injection_indicators text[],
    stated_goal text,
    content_source text,
    tenant_id text REFERENCES dim_tenant,
    agent_id text,
    release_version text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    event_time_utc timestamptz,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_record_id text NOT NULL,
    source_line bigint NOT NULL CHECK (source_line > 0),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version),
    FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);

CREATE TABLE IF NOT EXISTS fact_tool_call (
    event_id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES fact_session,
    tool_id text NOT NULL,
    tool_version text NOT NULL,
    status text,
    retry_number integer CHECK (retry_number >= 0),
    error_class text,
    target_resource text,
    is_policy_violation boolean,
    FOREIGN KEY (tool_id, tool_version) REFERENCES dim_tool,
    tenant_id text REFERENCES dim_tenant,
    agent_id text,
    release_version text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    event_time_utc timestamptz,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_record_id text NOT NULL,
    source_line bigint NOT NULL CHECK (source_line > 0),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version),
    FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);

CREATE TABLE IF NOT EXISTS fact_network_flow (
    flow_id text PRIMARY KEY,
    session_id text NOT NULL REFERENCES fact_session,
    dst_host text,
    dst_ip text,
    dst_port integer CHECK (dst_port BETWEEN 0 AND 65535),
    verdict text,
    is_egress_violation boolean,
    tenant_id text REFERENCES dim_tenant,
    agent_id text,
    release_version text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    event_time_utc timestamptz,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_record_id text NOT NULL,
    source_line bigint NOT NULL CHECK (source_line > 0),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version),
    FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);

CREATE TABLE IF NOT EXISTS fact_sandbox_decision (
    session_id text REFERENCES fact_session,
    action text,
    decision text,
    target_resource text,
    PRIMARY KEY (source_file_id, source_line),
    tenant_id text REFERENCES dim_tenant,
    agent_id text,
    release_version text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    event_time_utc timestamptz,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_record_id text NOT NULL,
    source_line bigint NOT NULL CHECK (source_line > 0),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version),
    FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);

CREATE TABLE IF NOT EXISTS fact_siem_alert (
    alert_id text PRIMARY KEY,
    session_id text REFERENCES fact_session,
    flow_id text REFERENCES fact_network_flow,
    severity text,
    technique_id text,
    match_status text,
    tenant_id text REFERENCES dim_tenant,
    agent_id text,
    release_version text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    event_time_utc timestamptz,
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_record_id text NOT NULL,
    source_line bigint NOT NULL CHECK (source_line > 0),
    FOREIGN KEY (agent_id, release_version) REFERENCES dim_agent (agent_id, release_version),
    FOREIGN KEY (sandbox_profile_id, policy_version_applied)
        REFERENCES dim_policy (sandbox_profile_id, policy_version)
);

CREATE TABLE IF NOT EXISTS fact_rejected_record (
    source_file_id bigint NOT NULL REFERENCES dim_source_file,
    source_line bigint NOT NULL CHECK (source_line > 0),
    record_id text NOT NULL DEFAULT '',
    source_record_id text,
    reason reject_reason NOT NULL,
    raw_payload jsonb NOT NULL,
    tenant_id text,
    agent_id text,
    release_version text,
    session_id text,
    agent_sk bigint REFERENCES dim_agent,
    sandbox_profile_id text,
    policy_version_applied integer,
    event_type text,
    event_time_utc timestamptz,
    date_key integer REFERENCES dim_date,
    time_key integer REFERENCES dim_time,
    PRIMARY KEY (source_file_id, source_line, record_id)
);
