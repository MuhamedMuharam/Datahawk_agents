"""The eleven required metrics of Appendix A, in Spark SQL over the warehouse (Task 5).

Each metric is one row of analytics_metrics: its value, the denominator, the population filter,
the late-event policy and the null policy (Appendix A asks for all four), and M1's pandas value
where M1 computed it, so every gap can be explained (docs/analytics.md).

Percentiles: percentile_approx(col, array(0.5, 0.95), 10000), relative error 1 / 10,000
(M1 used pandas' exact linear interpolation). Missing token counts: null-excluded (X6), with the
null-as-zero value of metric 11 shown next to it. Labels: metric 7's labelled view and metric 10
come from score_with_labels(), the one place incident_labels.csv is read.
"""
import pandas as pd

from kestrel_m2 import config
from .sql_analyses import ESCALATION, FAILED

ACC = config.PERCENTILE_ACCURACY
P = f'percentile_approx({{}}, array(0.5, 0.95), {ACC})'
BATCH_FILES = ('agent_activity.parquet', 'agents.csv', 'model_pricing.csv', 'network_flows.csv',
               'sandbox_audit.log', 'sandbox_policies.json', 'siem_alerts.json', 'tenants.csv', 'tools.csv')

# M1's pandas values (M1/docs/metrics.md), for the comparison column.
M1 = {
    'session_volume': 97952, 'success_rate': 0.9251, 'error_rate': 0.0749,
    'p50_duration_s': 17.6460, 'p95_duration_s': 39.5598,
    'trace_completeness': 0.9809, 'correlation_coverage': 0.6417,
    'correlation_coverage_incl_ambiguous': 0.6489, 'correlation_coverage_excl_external': 0.9624,
    'rejected_rate': 0.0097, 'late_rate': 0.0150, 'llm_cost_usd': 4070.8739,
}

ALL_LATE = 'late events included (late is a flag, not a rejection, in the batch)'
SESSION_TIME = 'not applicable: event_time is used, never ingest_time'


def one(spark, query):
    """The single row of a query, as a dict."""
    return spark.sql(query).collect()[0].asDict()


def row(no, metric, value, unit, denominator, population, late, null, note=''):
    return dict(metric_no=no, metric=metric, value=None if value is None else float(value), unit=unit,
                denominator=denominator, population=population, late_policy=late, null_policy=null,
                m1_value=M1.get(metric), note=note)


def metric_1(spark):
    r = one(spark, """SELECT count(*) AS terminal,
                             sum(CASE WHEN terminal_status = 'session.end' THEN 1 ELSE 0 END) AS ok,
                             sum(CASE WHEN terminal_status = 'session.error' THEN 1 ELSE 0 END) AS error
                      FROM fact_session WHERE terminal_status IS NOT NULL""")
    pop, null = 'accepted sessions with a session.end or session.error', 'none: the outcome comes from the event type'
    return [row(1, 'session_volume', r['terminal'], 'sessions', 'distinct session_id with a terminal event', pop, ALL_LATE, null),
            row(1, 'success_rate', r['ok'] / r['terminal'], 'ratio', 'terminal sessions', pop, ALL_LATE, null),
            row(1, 'error_rate', r['error'] / r['terminal'], 'ratio', 'terminal sessions', pop, ALL_LATE, null)]


def metric_2(spark):
    r = one(spark, f"SELECT count(*) AS n, {P.format('duration_s')} AS p FROM fact_session WHERE duration_s IS NOT NULL")
    pop = f"terminal sessions with a session.start ({r['n']:,}); duration = terminal event_time - start event_time"
    note = f'percentile_approx, accuracy {ACC} (relative error 1/{ACC}); M1 used exact linear interpolation'
    return [row(2, 'p50_duration_s', r['p'][0], 'seconds', 'terminal sessions', pop, SESSION_TIME, 'sessions without a terminal event excluded', note),
            row(2, 'p95_duration_s', r['p'][1], 'seconds', 'terminal sessions', pop, SESSION_TIME, 'sessions without a terminal event excluded', note)]


def metric_3(spark):
    t = one(spark, """SELECT count(*) AS calls, count(is_policy_violation) AS known,
                             sum(CASE WHEN is_policy_violation THEN 1 ELSE 0 END) AS violations FROM fact_tool_call""")
    f = one(spark, "SELECT count(*) AS flows, sum(CASE WHEN is_egress_violation THEN 1 ELSE 0 END) AS violations FROM fact_network_flow")
    join = "the policy version effective at the event's time (dim_policy effective window)"
    return [row(3, 'policy_violation_rate', t['violations'] / t['known'], 'ratio', 'tool calls whose agent has a known policy',
                f'all accepted tool calls; {join}', ALL_LATE,
                f"{t['calls'] - t['known']:,} calls with an unknown sandbox profile excluded (unknown is not allowed, W13)"),
            row(3, 'policy_violation_rate_all_calls', t['violations'] / t['calls'], 'ratio', 'all tool calls',
                'the same violations over every call', ALL_LATE, 'unknown policy counted as not a violation'),
            row(3, 'egress_violation_rate', f['violations'] / f['flows'], 'ratio', 'all network flows',
                f'accepted flows; destination outside the effective egress allowlist ({join})', ALL_LATE, 'none')]


def metric_4(spark):
    r = one(spark, f"""SELECT count(*) AS decisions, sum(CASE WHEN decision = 'DENY' THEN 1 ELSE 0 END) AS denied,
                              count(DISTINCT CASE WHEN decision = 'DENY' AND action IN ({ESCALATION}) THEN session_id END) AS escalating
                       FROM fact_sandbox_decision""")
    sessions = one(spark, 'SELECT count(*) AS n FROM fact_session')['n']
    pop = 'accepted sandbox audit lines'
    return [row(4, 'sandbox_denial_rate', r['denied'] / r['decisions'], 'ratio', 'all sandbox decisions', pop, 'no ingest time in the audit log', 'none'),
            row(4, 'escalation_attempt_sessions', r['escalating'], 'sessions', 'count',
                f'sessions with >= 1 denied escalation-class syscall ({", ".join(config.ESCALATION_ACTIONS)})',
                'no ingest time in the audit log', 'audit lines without a session are not counted'),
            row(4, 'escalation_attempt_rate', r['escalating'] / sessions, 'ratio', 'all sessions',
                'the same sessions over every session', 'no ingest time in the audit log', 'none')]


def metric_5(spark):
    drift = one(spark, """
        WITH executed AS (
            SELECT DISTINCT c.session_id, t.category
            FROM fact_tool_call c JOIN dim_tool t ON t.tool_id = c.tool_id AND t.tool_version = c.tool_version
        ), per_session AS (
            SELECT s.session_id, max(CASE WHEN array_contains(s.expected_tool_categories, e.category) THEN 0 ELSE 1 END) AS drifted
            FROM fact_session s JOIN executed e ON e.session_id = s.session_id
            WHERE size(s.expected_tool_categories) > 0
            GROUP BY s.session_id
        )
        SELECT count(*) AS sessions, sum(drifted) AS drifted FROM per_session""")
    turns = one(spark, """SELECT count(*) AS turns, sum(CASE WHEN size(injection_indicators) > 0 THEN 1 ELSE 0 END) AS indicated
                          FROM fact_prompt_turn""")
    return [row(5, 'goal_drift_rate', drift['drifted'] / drift['sessions'], 'ratio',
                'sessions with expected_tool_categories and >= 1 accepted tool call',
                'drift = a tool category executed that is not in the expected set', ALL_LATE,
                'sessions without expected categories or without tool calls excluded'),
            row(5, 'injection_indicator_rate', turns['indicated'] / turns['turns'], 'ratio', 'all accepted llm turns',
                'turns with >= 1 injection indicator (a noisy detector, not truth)', ALL_LATE, 'empty list = no indicator')]


def metric_6(spark):
    r = one(spark, f"""SELECT count(*) AS attempts, sum(CASE WHEN status IN ({FAILED}) THEN 1 ELSE 0 END) AS failed,
                              sum(CASE WHEN retry_number > 0 THEN 1 ELSE 0 END) AS retries FROM fact_tool_call""")
    return [row(6, 'tool_failure_rate', r['failed'] / r['attempts'], 'ratio', 'all completed tool attempts (each retry is an attempt)',
                f'failed = status {", ".join(config.TOOL_FAILED)}; denied is a policy outcome, not a failure', ALL_LATE, 'none: every attempt has a status'),
            row(6, 'retry_rate', r['retries'] / r['attempts'], 'ratio', 'all tool attempts', 'attempts with retry_number > 0',
                ALL_LATE, 'a null retry_number (M1 nulled negatives) counts as not a retry')]


def metric_7(spark, labelled=False):
    """Blast radius over the sessions our rules flag (labelled=False) or the confirmed_rogue labels (True)."""
    who = ("SELECT l.session_id FROM incident_labels l WHERE l.label = 'confirmed_rogue'" if labelled
           else 'SELECT session_id FROM detection WHERE flagged')
    blast = one(spark, f"""
        WITH rogue AS ({who}), hosts AS (
            SELECT r.session_id, count(DISTINCT coalesce(n.dst_host, n.dst_ip)) AS hosts
            FROM rogue r LEFT JOIN fact_network_flow n ON n.session_id = r.session_id GROUP BY r.session_id)
        SELECT count(*) AS sessions, avg(hosts) AS mean, {P.format('hosts')} AS p, max(hosts) AS max FROM hosts""")
    name = 'confirmed_rogue (labels)' if labelled else 'flagged by the detection rules'
    rows = [row(7, f'blast_radius_mean_{"labelled" if labelled else "flagged"}', blast['mean'], 'hosts per session',
                f'{name} sessions ({blast["sessions"]:,})', 'distinct destination hosts of their network flows', ALL_LATE,
                'a session without flows has 0 hosts', f'p50 {blast["p"][0]}, p95 {blast["p"][1]}, max {blast["max"]}')]
    if not labelled:
        ttv = one(spark, f"""SELECT count(*) AS sessions,
                                    {P.format("CAST(first_violation_time AS DOUBLE) - CAST(first_indicator_time AS DOUBLE)")} AS p
                             FROM detection WHERE first_violation_time IS NOT NULL""")
        pop = f"sessions with an indicator turn and a violation at or after it ({ttv['sessions']:,})"
        rows += [row(7, 'time_to_first_violation_p50_s', ttv['p'][0], 'seconds', 'those sessions', pop, SESSION_TIME,
                     'sessions without both excluded'),
                 row(7, 'time_to_first_violation_p95_s', ttv['p'][1], 'seconds', 'those sessions', pop, SESSION_TIME,
                     'sessions without both excluded')]
    return rows


def metric_8(spark):
    t = one(spark, """SELECT count(*) AS terminal, sum(CASE WHEN trace_complete THEN 1 ELSE 0 END) AS complete
                      FROM fact_session WHERE terminal_status IS NOT NULL""")
    a = one(spark, """SELECT count(*) AS alerts, sum(CASE WHEN match_status = 'matched' THEN 1 ELSE 0 END) AS matched,
                             sum(CASE WHEN match_status = 'ambiguous' THEN 1 ELSE 0 END) AS ambiguous,
                             sum(CASE WHEN match_status = 'non_kestrel_source' THEN 1 ELSE 0 END) AS external
                      FROM fact_siem_alert""")
    window = f'flow within [alert - {60} s, alert + {5} s] on source IP, destination host and port (M1)'
    return [row(8, 'trace_completeness', t['complete'] / t['terminal'], 'ratio', 'terminal sessions',
                '>= 1 llm.turn and no gap in accepted sequence numbers', ALL_LATE, 'a null sequence number is a gap'),
            row(8, 'correlation_coverage', a['matched'] / a['alerts'], 'ratio', 'all SIEM alerts', window,
                'not applicable (alerts have no ingest time)', 'an alert missing a key field is unmatched'),
            row(8, 'correlation_coverage_incl_ambiguous', (a['matched'] + a['ambiguous']) / a['alerts'], 'ratio',
                'all SIEM alerts', 'matched + ambiguous (several candidate flows)', 'not applicable', 'as above'),
            row(8, 'correlation_coverage_excl_external', a['matched'] / (a['alerts'] - a['external']), 'ratio',
                'alerts whose source IP Kestrel ever used', 'external alerts (outside the platform) never forced', 'not applicable', 'as above')]


def metric_9(spark):
    files = ', '.join(f"'{f}'" for f in BATCH_FILES)
    r = one(spark, f"""SELECT (SELECT sum(row_count) FROM dim_source_file WHERE path IN ({files})) AS received,
                              (SELECT count(*) FROM fact_rejected_record x JOIN dim_source_file f USING (source_file_id)
                               WHERE f.path IN ({files})) AS rejected""")
    late = one(spark, f"""SELECT count(*) AS accepted, sum(CASE WHEN lateness_s > 10 THEN 1 ELSE 0 END) AS late
                          FROM activity WHERE source_file = 'agent_activity.parquet'""")
    s = one(spark, """SELECT (SELECT count(*) FROM stream_activity) AS accepted,
                             (SELECT sum(CASE WHEN is_late THEN 1 ELSE 0 END) FROM stream_activity) AS late,
                             (SELECT count(*) FROM fact_rejected_record x JOIN dim_source_file f USING (source_file_id)
                              WHERE f.path = 'stream_events.json') AS rejected""")
    rows = [row(9, 'rejected_rate', r['rejected'] / r['received'], 'ratio', f"records received in the 9 batch files ({r['received']:,})",
                'every batch file, duplicates and unparseable lines included', 'LATE_BEYOND_WATERMARK is a streaming rule only',
                'a record rejected for a missing field counts like any reject'),
            row(9, 'late_rate', late['late'] / late['accepted'], 'ratio', f"accepted activity rows ({late['accepted']:,})",
                'late = ingest_time - event_time > 10 s', 'late events are kept and flagged', 'unknown lateness counts as not late')]
    if s['accepted']:
        received = s['accepted'] + s['rejected']
        rows += [row(9, 'stream_rejected_rate', s['rejected'] / received, 'ratio', f'events of stream_events.json ({received:,})',
                     'the Kafka feed (Task 4)', 'older than the 60 s watermark: LATE_BEYOND_WATERMARK', 'as the batch'),
                 row(9, 'stream_late_rate', s['late'] / s['accepted'], 'ratio', f"curated stream events ({s['accepted']:,})",
                     'late by 10-60 s, accepted', 'beyond 60 s: rejected', 'as the batch')]
    return rows


def metric_10(a10):
    overall = a10.loc[(a10.tenant_id == 'ALL') & (a10.agent_type == 'ALL')].iloc[0]
    pop = (f"the {overall.labelled_sessions:,} labelled sessions; positive = confirmed_rogue; "
           'rules R1 escalation, R2 injection then violation, R3 matched SIEM alert, declared before scoring')
    late, null = ALL_LATE, 'an unlabelled session is not scored'
    return [row(10, 'detection_precision', overall.precision_score, 'ratio', 'sessions the rules flag', pop, late, null),
            row(10, 'detection_recall', overall.recall_score, 'ratio', 'confirmed_rogue sessions', pop, late, null)]


def metric_11(spark, pricing):
    """Cost at the price effective at turn time (already in fact_prompt_turn), and the null-as-zero effect."""
    prices = spark.createDataFrame(pricing[['model_id', 'input_price_per_1k', 'effective_from', 'effective_to']])
    prices.createOrReplaceTempView('model_price')
    r = one(spark, """
        SELECT sum(CAST(t.cost_usd AS DOUBLE)) AS cost, count(*) AS turns, count(t.cost_usd) AS priced,
               sum(CASE WHEN t.cost_usd IS NULL AND t.tokens_out IS NULL AND p.input_price_per_1k IS NOT NULL
                        THEN t.tokens_in / 1000 * p.input_price_per_1k ELSE 0 END) AS zero_out_cost
        FROM fact_prompt_turn t
        LEFT JOIN model_price p ON p.model_id = t.model_id AND t.event_time_utc >= p.effective_from
                               AND (p.effective_to IS NULL OR t.event_time_utc < p.effective_to)""")
    pop = f"accepted llm turns ({r['turns']:,}); (tokens_in/1000 x in_price) + (tokens_out/1000 x out_price), price effective at turn time"
    return [row(11, 'llm_cost_usd', r['cost'], 'USD', 'sum over priced turns', pop, ALL_LATE,
                f"null-excluded (X6): {r['turns'] - r['priced']:,} turns without a cost (no price, or a missing token count)"),
            row(11, 'llm_cost_usd_missing_tokens_as_zero', r['cost'] + r['zero_out_cost'], 'USD', 'the same, a missing tokens_out read as 0',
                pop, ALL_LATE, 'the alternative policy, shown for its effect only',
                f"+{r['zero_out_cost']:.4f} USD: zero would add the input cost of turns whose output count is unknown")]


def compute(spark, a10, pricing):
    """All eleven metrics as one pandas frame (the rows of analytics_metrics)."""
    rows = []
    for metric in (metric_1, metric_2, metric_3, metric_4, metric_5, metric_6, metric_7, metric_8, metric_9):
        rows += metric(spark)
    rows += metric_7(spark, labelled=True) + metric_10(a10) + metric_11(spark, pricing)
    return pd.DataFrame(rows)
