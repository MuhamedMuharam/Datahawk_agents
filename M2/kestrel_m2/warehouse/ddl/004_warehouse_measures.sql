-- Additive migration: the existing Phase 0 database must receive these fields too.
ALTER TABLE fact_session
    ADD COLUMN IF NOT EXISTS terminal_event_id text,
    ADD COLUMN IF NOT EXISTS task_category text,
    ADD COLUMN IF NOT EXISTS start_sequence_number bigint,
    ADD COLUMN IF NOT EXISTS terminal_sequence_number bigint,
    ADD COLUMN IF NOT EXISTS start_ingest_time_utc timestamptz,
    ADD COLUMN IF NOT EXISTS terminal_ingest_time_utc timestamptz,
    ADD COLUMN IF NOT EXISTS event_count bigint NOT NULL DEFAULT 0 CHECK (event_count >= 0),
    ADD COLUMN IF NOT EXISTS llm_turn_count bigint NOT NULL DEFAULT 0 CHECK (llm_turn_count >= 0),
    ADD COLUMN IF NOT EXISTS late_event_count bigint NOT NULL DEFAULT 0 CHECK (late_event_count >= 0),
    ADD COLUMN IF NOT EXISTS trace_complete boolean NOT NULL DEFAULT false;
ALTER TABLE fact_prompt_turn
    ADD COLUMN IF NOT EXISTS sequence_number bigint NOT NULL DEFAULT 0 CHECK (sequence_number >= 0),
    ADD COLUMN IF NOT EXISTS ingest_time_utc timestamptz,
    ADD COLUMN IF NOT EXISTS lateness_s double precision,
    ADD COLUMN IF NOT EXISTS is_late boolean NOT NULL DEFAULT false;
ALTER TABLE fact_tool_call
    ADD COLUMN IF NOT EXISTS sequence_number bigint NOT NULL DEFAULT 0 CHECK (sequence_number >= 0),
    ADD COLUMN IF NOT EXISTS ingest_time_utc timestamptz,
    ADD COLUMN IF NOT EXISTS lateness_s double precision,
    ADD COLUMN IF NOT EXISTS is_late boolean NOT NULL DEFAULT false;
ALTER TABLE fact_network_flow ADD COLUMN IF NOT EXISTS src_ip text;
ALTER TABLE fact_siem_alert
    ADD COLUMN IF NOT EXISTS source_ip text,
    ADD COLUMN IF NOT EXISTS destination_host text,
    ADD COLUMN IF NOT EXISTS destination_port integer CHECK (destination_port BETWEEN 0 AND 65535);
ALTER TABLE agent_daily_behaviour
    ADD COLUMN IF NOT EXISTS tool_call_count bigint NOT NULL DEFAULT 0 CHECK (tool_call_count >= 0),
    ADD COLUMN IF NOT EXISTS known_policy_tool_call_count bigint NOT NULL DEFAULT 0 CHECK (known_policy_tool_call_count >= 0),
    ADD COLUMN IF NOT EXISTS network_flow_count bigint NOT NULL DEFAULT 0 CHECK (network_flow_count >= 0),
    ADD COLUMN IF NOT EXISTS egress_violation_count bigint NOT NULL DEFAULT 0 CHECK (egress_violation_count >= 0);
ALTER TABLE policy_violation_metrics
    ADD COLUMN IF NOT EXISTS network_flow_count bigint NOT NULL DEFAULT 0 CHECK (network_flow_count >= 0),
    ADD COLUMN IF NOT EXISTS egress_violation_count bigint NOT NULL DEFAULT 0 CHECK (egress_violation_count >= 0);
