"""A1-A5 of Appendix C, in the Spark DataFrame API (Task 5). Each function returns a lazy DataFrame.

Inputs (decision X1): the warehouse tables as temp views of the same name (run.load_views, JDBC),
and the curated activity as the partitioned Parquet of Task 2 (activity(), one folder per day).

    a01  daily session volume and policy-violation rate by agent version   tool calls -> sessions -> dim_agent
    a02  approx p50/p95 session duration by agent type and hour band      percentile_approx
    a03  token, cost and turn distribution by agent version and tenant    prompt turns
    a04  per-session escalation chain: ordered violations, time deltas    Window + row_number + lag
    a05  trace-completeness, late-event and rejected rate by event type   Parquet + fact_rejected_record
    a04_self_join  the bonus: A4 again without a window function, to check the window version
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from kestrel_m2 import config

LATE_S = 10   # Appendix A: late = ingest_time - event_time > 10 s


def activity(spark):
    """The curated activity (Task 2): Parquet partitioned by event_date, read by the Spark server."""
    return spark.read.parquet(f'{config.SPARK_OUTPUT_DIR}/parquet/activity')


def _rate(numerator, denominator):
    return F.when(F.col(denominator) > 0, F.col(numerator) / F.col(denominator))


def _percentiles(column, prefix):
    """p50 and p95 with percentile_approx (relative error 1 / config.PERCENTILE_ACCURACY)."""
    p = F.percentile_approx(column, [0.5, 0.95], config.PERCENTILE_ACCURACY)
    return [p[0].cast('double').alias(f'{prefix}_p50'), p[1].cast('double').alias(f'{prefix}_p95')]


def sessions_with_calls(spark):
    """A1's first join: every session (JDBC) with its tool-call counts (Parquet), one row per session."""
    calls = (activity(spark)
             .where(F.col('activity_type') == 'tool_call')
             .groupBy('session_id')
             .agg(F.count('*').alias('tool_calls'),
                  F.count('is_policy_violation').alias('known'),
                  F.sum(F.col('is_policy_violation').cast('int')).alias('violations')))
    sessions = spark.table('fact_session').select(
        'session_id', 'agent_id', 'release_version', F.to_date('started_at').alias('day'))
    return sessions.join(calls, 'session_id', 'left')


def a01(spark, broadcast_agents=True):
    """One row per (day, agent version): sessions started that day, their tool calls and violations.

    The multi-table join of Task 5: tool calls (Parquet) -> sessions (JDBC) -> dim_agent (JDBC).
    The skew response (X4) is the broadcast of dim_agent: without it the join shuffles every row by
    agent version, and ag_004 alone fills one partition. A session's calls count on its start day.
    """
    agents = spark.table('dim_agent').select('agent_id', 'release_version', 'agent_name')
    if broadcast_agents:
        agents = F.broadcast(agents)
    return (sessions_with_calls(spark)
            .join(agents, ['agent_id', 'release_version'])
            .groupBy('day', 'agent_id', 'release_version', 'agent_name')
            .agg(F.count('*').alias('sessions'),
                 F.coalesce(F.sum('tool_calls'), F.lit(0)).alias('tool_calls'),
                 F.coalesce(F.sum('known'), F.lit(0)).alias('tool_calls_known_policy'),
                 F.coalesce(F.sum('violations'), F.lit(0)).alias('policy_violations'))
            .withColumn('policy_violation_rate', _rate('policy_violations', 'tool_calls_known_policy'))
            .withColumn('date_key', F.date_format('day', 'yyyyMMdd').cast('int')))


def a02(spark):
    """One row per (agent type, hour band): approximate p50/p95 duration of terminal sessions."""
    sessions = spark.table('fact_session').where(F.col('duration_s').isNotNull())
    agents = F.broadcast(spark.table('dim_agent').select('agent_id', 'release_version', 'agent_type'))
    hours = F.broadcast(spark.table('dim_time').select('time_key', 'hour_band'))
    return (sessions.join(agents, ['agent_id', 'release_version']).join(hours, 'time_key')
            .groupBy('agent_type', 'hour_band')
            .agg(F.count('*').alias('sessions'), *_percentiles('duration_s', 'duration_s'))
            .withColumnRenamed('duration_s_p50', 'p50_duration_s')
            .withColumnRenamed('duration_s_p95', 'p95_duration_s'))


def a03(spark):
    """One row per (agent version, tenant): turns, tokens (missing counts excluded) and cost."""
    turns = spark.table('fact_prompt_turn').withColumn('cost', F.col('cost_usd').cast('double'))
    return (turns.groupBy('agent_id', 'release_version', 'tenant_id')
            .agg(F.countDistinct('session_id').alias('sessions'),
                 F.count('*').alias('turns'),
                 F.avg('tokens_in').alias('tokens_in_avg'), *_percentiles('tokens_in', 'tokens_in'),
                 F.avg('tokens_out').alias('tokens_out_avg'), *_percentiles('tokens_out', 'tokens_out'),
                 F.sum(F.col('tokens_out').isNull().cast('int')).alias('turns_missing_tokens_out'),
                 F.sum('cost').alias('cost_usd'),
                 F.avg('cost').alias('cost_per_turn_avg'),
                 F.sum(F.col('cost').isNull().cast('int')).alias('turns_without_cost'))
            .withColumn('turns_per_session', F.col('turns') / F.col('sessions')))


def violations(spark):
    """Every violation of a session, one row each: a tool call outside the policy, an egress flow
    outside the allowlist, or a sandbox DENY."""
    tool = (spark.table('fact_tool_call').where(F.col('is_policy_violation'))
            .select('session_id', 'event_time_utc', F.lit('tool_policy').alias('violation_kind'),
                    F.col('tool_id').alias('detail'), F.col('event_id').alias('source_record_id')))
    egress = (spark.table('fact_network_flow').where(F.col('is_egress_violation'))
              .select('session_id', 'event_time_utc', F.lit('egress').alias('violation_kind'),
                      F.col('dst_host').alias('detail'), F.col('flow_id').alias('source_record_id')))
    denied = (spark.table('fact_sandbox_decision').where(F.col('decision') == 'DENY')
              .select('session_id', 'event_time_utc', F.lit('sandbox_deny').alias('violation_kind'),
                      F.col('action').alias('detail'), 'source_record_id'))
    return (tool.unionByName(egress).unionByName(denied)
            .where(F.col('session_id').isNotNull() & F.col('event_time_utc').isNotNull()))


ORDER = ['event_time_utc', 'violation_kind', 'source_record_id']   # time, ties broken the same way every run


def a04(spark):
    """One row per violation of a session, in order, with the time since the previous and the first one."""
    in_session = Window.partitionBy('session_id').orderBy(*ORDER)
    seconds = lambda later, earlier: later.cast('double') - earlier.cast('double')
    return (violations(spark)
            .withColumn('step', F.row_number().over(in_session))
            .withColumn('previous_kind', F.lag('violation_kind').over(in_session))
            .withColumn('seconds_since_previous',
                        seconds(F.col('event_time_utc'), F.lag('event_time_utc').over(in_session)))
            .withColumn('seconds_since_first',
                        seconds(F.col('event_time_utc'), F.first('event_time_utc').over(in_session))))


def a04_self_join(spark):
    """The bonus check: A4 with joins only. A violation's step = 1 + the violations of its session
    that come before it; its previous violation is the row of the same session at step - 1."""
    v = violations(spark)
    a, b = v.alias('a'), v.alias('b')
    earlier = ((F.col('b.event_time_utc') < F.col('a.event_time_utc'))
               | ((F.col('b.event_time_utc') == F.col('a.event_time_utc'))
                  & ((F.col('b.violation_kind') < F.col('a.violation_kind'))
                     | ((F.col('b.violation_kind') == F.col('a.violation_kind'))
                        & (F.col('b.source_record_id') < F.col('a.source_record_id'))))))
    stepped = (a.join(b, (F.col('a.session_id') == F.col('b.session_id')) & earlier, 'left')
               .groupBy(*[F.col(f'a.{c}') for c in v.columns])
               .agg((F.count('b.source_record_id') + 1).cast('int').alias('step')))
    first = stepped.groupBy('session_id').agg(F.min('event_time_utc').alias('first_time'))
    previous = stepped.select('session_id', (F.col('step') + 1).alias('step'),
                              F.col('violation_kind').alias('previous_kind'),
                              F.col('event_time_utc').alias('previous_time'))
    return (stepped.join(previous, ['session_id', 'step'], 'left').join(first, 'session_id')
            .withColumn('seconds_since_previous', F.col('event_time_utc').cast('double') - F.col('previous_time').cast('double'))
            .withColumn('seconds_since_first', F.col('event_time_utc').cast('double') - F.col('first_time').cast('double'))
            .drop('previous_time', 'first_time'))


def event_type():
    """The activity event type of a canonical row: lifecycle rows keep their name, turns and calls get theirs."""
    return (F.when(F.col('activity_type') == 'prompt_turn', F.lit('llm.turn'))
            .when(F.col('activity_type') == 'tool_call', F.lit('tool.call'))
            .otherwise(F.col('activity_subtype')))


def a05(spark):
    """One row per event type: late rate, rejected rate, and how many of its events sit in a
    trace-complete session (among events of terminal sessions)."""
    events = (activity(spark).where(F.col('source_file') == 'agent_activity.parquet')
              .select('session_id', event_type().alias('event_type'), 'lateness_s'))
    sessions = spark.table('fact_session').select(
        'session_id', F.col('finished_at').isNotNull().alias('terminal'), 'trace_complete')
    accepted = (events.join(sessions, 'session_id', 'left')
                .groupBy('event_type')
                .agg(F.count('*').alias('accepted'),
                     F.sum((F.col('lateness_s') > LATE_S).cast('int')).alias('late'),
                     F.sum(F.col('terminal').cast('int')).alias('events_in_terminal_sessions'),
                     F.sum((F.col('terminal') & F.col('trace_complete')).cast('int')).alias('trace_complete_events')))
    activity_file = spark.table('dim_source_file').where(F.col('path') == 'agent_activity.parquet').select('source_file_id')
    rejected = (spark.table('fact_rejected_record').join(F.broadcast(activity_file), 'source_file_id')
                .groupBy('event_type').agg(F.count('*').alias('rejected')))
    zero = lambda c: F.coalesce(F.col(c), F.lit(0)).alias(c)
    return (accepted.join(rejected, 'event_type', 'full')
            .select('event_type', zero('accepted'), zero('late'), zero('rejected'),
                    zero('events_in_terminal_sessions'), zero('trace_complete_events'))
            .withColumn('late_rate', _rate('late', 'accepted'))
            .withColumn('received', F.col('accepted') + F.col('rejected'))
            .withColumn('rejected_rate', _rate('rejected', 'received'))
            .withColumn('trace_complete_rate', _rate('trace_complete_events', 'events_in_terminal_sessions'))
            .drop('received', 'trace_complete_events'))
