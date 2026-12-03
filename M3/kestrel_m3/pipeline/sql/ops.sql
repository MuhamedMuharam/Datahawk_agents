-- Run metadata of the kestrel_pipeline DAG, in its own schema. One row per DAG run, by design:
-- these tables record runs, they are not warehouse data, so the run-twice check leaves them out.

CREATE SCHEMA IF NOT EXISTS ops;

-- One row per DAG run: when the data was ready ("data as of" on the dashboard) and what the
-- checks found. snapshot: row count and checksum of every warehouse table after the run.
CREATE TABLE IF NOT EXISTS ops.pipeline_run (
    run_id      text PRIMARY KEY,
    data_as_of  timestamptz,
    checked_at  timestamptz,
    status      text NOT NULL,            -- prepared (dashboard prep done) / checked / failed
    snapshot    jsonb,
    report      jsonb
);

-- One row per DAG run: what the replay sent and what the consumer decided.
CREATE TABLE IF NOT EXISTS ops.stream_replay (
    run_id               text PRIMARY KEY,
    replay_started       timestamptz,
    replay_finished      timestamptz,
    messages_sent        bigint,          -- events + one EOS per partition
    consume_finished     timestamptz,
    messages_read        bigint,
    decided              jsonb,           -- this run's new decisions: accepted / reason -> count
    already_in_warehouse bigint,          -- read again and skipped: decided by an earlier run
    curated_total        bigint,          -- stream_events.json in the warehouse after this run
    rejected_total       bigint,
    events_in_file       bigint
);

GRANT USAGE ON SCHEMA ops TO kestrel_reader;
