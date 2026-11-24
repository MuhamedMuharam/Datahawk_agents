"""Task 5: Spark reads the warehouse, runs the ten analyses and the eleven metrics, writes them back.

    python -m kestrel_m2.analytics.run          needs the spark service and a loaded warehouse

Where things run (Lab 7, Spark Connect): this program is a thin client. The Spark server in Docker
reads PostgreSQL itself over JDBC, so it uses the Compose address postgres:5432 (config.SPARK_JDBC_URL)
even when this program runs on your laptop, and reads the Parquet files under /app/M2/output.

  1 views     every warehouse table as a temp view of the same name (JDBC), plus 'activity', the
              partitioned Parquet of Task 2 (decision X1: warehouse over JDBC, the big activity side
              of A1 and A5 from Parquet)
  2 analyses  A1-A5 (dataframe_analyses.py) and A6-A9 (sql_analyses.py); detection rules declared
  3 skew      where activity concentrates; A1's plan three ways: Spark's default, before (no
              broadcast) and after (dim_agent broadcast, X4); timed best of 3; explain() and
              explain('formatted') -> output/analytics/
  4 bonus     A4 with a window function == A4 with self-joins, row for row
  5 labels    incident_labels.csv read ONCE: A10 and the label-based blast radius
  6 metrics   the eleven metrics of Appendix A (metrics.py)
  7 persist   every result -> analytics_* in ONE transaction: each table emptied, then the result
              inserted with the warehouse's write_table (Pandera check, keyed) (decision X2)
"""
import contextlib
import io
import json
import re
import time

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from psycopg import sql
from sqlalchemy import create_engine, text

from kestrel_m2 import config
from kestrel_m2.warehouse.load import write_table
from . import dataframe_analyses as df_api, metrics, sql_analyses
from .dataframe_analyses import activity

SCHEMA = config.M2_DIR / 'kestrel_m2' / 'analytics' / 'schema.sql'
REPORT_DIR = config.OUTPUT_DIR / 'analytics'

# The star schema of Task 2 and the curated stream of Task 4, read by the analyses.
WAREHOUSE_TABLES = [
    'dim_tenant', 'dim_agent', 'dim_tool', 'dim_policy', 'policy_allowed_tool', 'policy_egress_host',
    'policy_denied_port', 'dim_date', 'dim_time', 'dim_source_file',
    'fact_session', 'fact_prompt_turn', 'fact_tool_call', 'fact_network_flow', 'fact_sandbox_decision',
    'fact_siem_alert', 'fact_rejected_record', 'stream_activity',
]
# The big facts are read over several JDBC connections at once, split on date_key (yyyymmdd).
PARALLEL_READS = {'fact_prompt_turn', 'fact_tool_call', 'fact_sandbox_decision'}
JDBC_PARTITIONS = 4

# result name -> analytics table
TABLES = {
    'a01': 'analytics_a01_daily_sessions_violations', 'a02': 'analytics_a02_duration_by_agent_type_hour',
    'a03': 'analytics_a03_tokens_cost_turns', 'a04': 'analytics_a04_escalation_chain',
    'a05': 'analytics_a05_quality_by_event_type', 'a06': 'analytics_a06_top_agents_p95',
    'a07': 'analytics_a07_tool_category_rates', 'a08': 'analytics_a08_week_over_week_violations',
    'a09': 'analytics_a09_attempts_before_terminal', 'a10': 'analytics_a10_detection_by_tenant_agent_type',
    'metrics': 'analytics_metrics',
}


# --- 1 · Spark and the views ----------------------------------------------------------------

def session():
    """A Spark Connect session to the Spark server in Docker, in UTC like every timestamp in M2."""
    spark = SparkSession.builder.remote(config.SPARK_REMOTE).appName('kestrel-m2-analytics').getOrCreate()
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    return spark


def read_table(spark, name):
    """One warehouse table as a Spark DataFrame, read by the Spark server over JDBC (lazy: nothing is read yet)."""
    reader = (spark.read.format('jdbc')
              .option('url', config.SPARK_JDBC_URL)
              .option('dbtable', name)
              .options(**config.SPARK_JDBC_PROPERTIES))
    if name in PARALLEL_READS:
        reader = (reader.option('partitionColumn', 'date_key').option('lowerBound', 20260130)
                  .option('upperBound', 20260402).option('numPartitions', JDBC_PARTITIONS))
    return reader.load()


def load_views(spark, tables=WAREHOUSE_TABLES):
    """Register every warehouse table, and the Parquet activity, as temp views; returns {name: DataFrame}."""
    frames = {name: read_table(spark, name) for name in tables}
    frames['activity'] = activity(spark)
    for name, frame in frames.items():
        frame.createOrReplaceTempView(name)
    return frames


def check_views(frames):
    """Each warehouse view's row count, as Spark reads it, next to PostgreSQL's. Returns the mismatches."""
    engine = create_engine(config.DATABASE_URL)
    try:
        with engine.connect() as connection:
            expected = {name: connection.execute(text(f'SELECT count(*) FROM {name}')).scalar()
                        for name in frames if name != 'activity'}
    finally:
        engine.dispose()
    return {name: (frames[name].count(), n) for name, n in expected.items() if frames[name].count() != n}


# --- 3 · skew and the plan --------------------------------------------------------------------

def best_of(action, n=3):
    times = []
    for _ in range(n):
        started = time.perf_counter()
        action()
        times.append(time.perf_counter() - started)
    return min(times)


def explain_text(frame, mode='formatted'):
    """A plan as text (Spark Connect prints it on the client). mode 'simple' is plain explain(), the
    format of Lab 7: each Exchange shows its keys and partition count inline. 'formatted' numbers the
    nodes and lists each node's details (scanned columns, pushed filters, join keys) below the tree."""
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        frame.explain(mode=mode)
    return buffer.getvalue()


def join_types(plan):
    """The join operators of a plan, top to bottom: the last join of the query comes first."""
    return re.findall(r'\b(SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin|BroadcastNestedLoopJoin)\b', plan)


@contextlib.contextmanager
def no_broadcast(spark):
    """Switch broadcasting off, also adaptively at run time: the 'before' of X4. Without this, Spark
    broadcasts the Parquet side on its own, and adaptive execution may turn the sort-merge join into a
    broadcast at run time, once both sides have already been shuffled by agent."""
    keys = ('spark.sql.autoBroadcastJoinThreshold', 'spark.sql.adaptive.autoBroadcastJoinThreshold')
    for key in keys:
        spark.conf.set(key, '-1')
    try:
        yield
    finally:
        for key in keys:
            spark.conf.unset(key)


def partition_shares(frame, *keys, partitions=None):
    """Rows per shuffle partition if `frame` is hash-partitioned on `keys`, as Spark's join would do,
    into `partitions` partitions (default: this session's spark.sql.shuffle.partitions)."""
    n = partitions or int(spark_conf(frame, 'spark.sql.shuffle.partitions'))
    sizes = (frame.repartition(n, *keys).groupBy(F.spark_partition_id().alias('p')).count()
             .toPandas()['count'].sort_values(ascending=False))
    return dict(partitions=n, non_empty=int(len(sizes)), largest_share=float(sizes.iloc[0] / sizes.sum()),
                largest_rows=int(sizes.iloc[0]), rows=int(sizes.sum()))


def spark_conf(frame, key):
    return frame.sparkSession.conf.get(key)


def skew(spark):
    """Where activity concentrates, and A1's plan three ways (decision X4), all with the same result:
      default  no hint: Spark's own plan. A JDBC table has no size estimate, so it plans a sort-merge
               join with dim_agent: both sides shuffled by agent version
      before   broadcasting switched off (no_broadcast): sort-merge joins only; the measured baseline
      after    our hint, F.broadcast(dim_agent): no shuffle by agent at all
    The skewed shuffle is measured at this server's spark.sql.shuffle.partitions and at Spark's default
    200 (a cluster): one hot key fills one partition however many there are, so skew grows with scale.
    """
    calls = spark.table('fact_tool_call')
    share = lambda column: (calls.groupBy(column).count().orderBy(F.desc('count')).limit(1)
                            .withColumn('share', F.col('count') / calls.count()).collect()[0])
    agent, tenant = share('agent_id'), share('tenant_id')
    rows = df_api.sessions_with_calls(spark)
    plans = {'default': explain_text(df_api.a01(spark, broadcast_agents=False), 'simple')}
    with no_broadcast(spark):
        before = df_api.a01(spark, broadcast_agents=False)
        plans['before_simple'], plans['before'] = explain_text(before, 'simple'), explain_text(before)
        before_s = best_of(lambda: before.collect())
    after = df_api.a01(spark, broadcast_agents=True)
    plans['after_simple'], plans['after'] = explain_text(after, 'simple'), explain_text(after)
    after_s = best_of(lambda: after.collect())
    by_agent = ('agent_id', 'release_version')
    report = dict(
        hottest_agent=dict(agent_id=agent['agent_id'], tool_calls=agent['count'], share=agent['share']),
        hottest_tenant=dict(tenant_id=tenant['tenant_id'], tool_calls=tenant['count'], share=tenant['share']),
        default=dict(joins=join_types(plans['default'])),   # top to bottom: the join with dim_agent first
        before=dict(join='sort-merge join on (agent_id, release_version)', seconds_best_of_3=before_s,
                    shuffle_by_agent=partition_shares(rows, *by_agent),
                    shuffle_by_agent_at_200=partition_shares(rows, *by_agent, partitions=200)),
        after=dict(join='broadcast hash join of dim_agent (our hint; a JDBC table has no size estimate, so Spark '
                        'never plans it on its own); Spark also broadcasts the aggregated tool calls '
                        '(Parquet has statistics): the session rows are not shuffled at all',
                   seconds_best_of_3=after_s,
                   if_hashed_by_session=partition_shares(rows, 'session_id'),        # for comparison: an even key
                   if_hashed_by_session_at_200=partition_shares(rows, 'session_id', partitions=200)),
    )
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    for name, plan in plans.items():
        (REPORT_DIR / f'explain_a01_{name}.txt').write_text(plan)
    (REPORT_DIR / 'skew.json').write_text(json.dumps(report, indent=2) + '\n')
    return report


# --- 4 · the bonus ----------------------------------------------------------------------------

A04_COMPARED = ['session_id', 'step', 'source_record_id', 'previous_kind', 'seconds_since_previous', 'seconds_since_first']


def check_window_bonus(spark):
    """A4 with a window function and A4 with self-joins must give the same rows. Returns the row count."""
    window = df_api.a04(spark).select(A04_COMPARED)
    joins = df_api.a04_self_join(spark).select(A04_COMPARED)
    only_window, only_joins = window.exceptAll(joins).count(), joins.exceptAll(window).count()
    if only_window or only_joins:
        raise SystemExit(f'A4: window and self-join differ ({only_window} / {only_joins} rows)')
    return window.count()


# --- 7 · persist --------------------------------------------------------------------------------

def to_pandas(frame):
    """A Spark result as pandas, with timestamps marked UTC (the session time zone)."""
    result = frame.toPandas()
    for column in result:
        if pd.api.types.is_datetime64_dtype(result[column]):
            result[column] = result[column].dt.tz_localize('UTC')
    return result


def persist_all(results):
    """Every result in ONE transaction: empty its table, then insert it with write_table (checked, keyed)."""
    engine = create_engine(config.DATABASE_URL)
    try:
        with engine.begin() as connection:
            cursor = connection.connection.driver_connection.cursor()
            cursor.execute("SET LOCAL TIME ZONE 'UTC'")
            cursor.execute(SCHEMA.read_text())
            for name, frame in results.items():
                table = TABLES[name]
                cursor.execute(sql.SQL('DELETE FROM {}').format(sql.Identifier(table)))
                write_table(cursor, table, frame, keys=config.ANALYTICS_KEYS[table])
    finally:
        engine.dispose()


# --- the run ------------------------------------------------------------------------------------

def run():
    started = time.perf_counter()
    spark = session()
    frames = load_views(spark)                                            # 1
    mismatches = check_views(frames)
    if mismatches:
        raise SystemExit(f'Spark and PostgreSQL disagree on row counts: {mismatches}')
    print(f'1 views: {len(frames)} (the warehouse over JDBC + the Parquet activity)', flush=True)

    spark_results = {name: getattr(df_api, name)(spark) for name in ('a01', 'a02', 'a03', 'a04', 'a05')}   # 2
    spark_results.update({name: spark.sql(query) for name, query in sql_analyses.SQL.items()})
    sql_analyses.detection(spark)
    results = {name: to_pandas(frame) for name, frame in spark_results.items()}
    print('2 analyses: ' + ', '.join(f'{n.upper()} {len(r):,}' for n, r in results.items()), flush=True)

    report = skew(spark)                                                   # 3
    print(f"3 skew: {report['hottest_agent']['agent_id']} has {report['hottest_agent']['share']:.1%} of tool calls, "
          f"{report['hottest_tenant']['tenant_id']} {report['hottest_tenant']['share']:.1%}; A1 "
          f"{report['before']['seconds_best_of_3']:.2f} s -> {report['after']['seconds_best_of_3']:.2f} s "
          f"with dim_agent broadcast (explain in {REPORT_DIR.relative_to(config.OUTPUT_DIR).as_posix()}/)", flush=True)

    print(f'4 bonus: A4 window == self-join on all {check_window_bonus(spark):,} rows', flush=True)   # 4

    labels = pd.read_csv(config.DATA_DIR / 'incident_labels.csv')         # 5: the only read of the labels
    a10, _ = sql_analyses.score_with_labels(spark, labels)
    results['a10'] = to_pandas(a10)
    print('5 labels: read once, A10 scored', flush=True)

    pricing = pd.read_parquet(config.OUTPUT_DIR / 'silver' / 'model_pricing.parquet')                  # 6
    for column in ('effective_from', 'effective_to'):
        pricing[column] = pricing[column].dt.tz_convert('UTC').dt.tz_localize(None)
    results['metrics'] = metrics.compute(spark, results['a10'], pricing)
    print(f"6 metrics: {len(results['metrics'])} values for the 11 metrics", flush=True)

    persist_all(results)                                                   # 7
    print(f'7 persisted: {len(results)} analytics tables in one transaction', flush=True)
    print(f'Done in {time.perf_counter() - started:.0f} s.')
    return results, report


def main():
    results, _ = run()
    with pd.option_context('display.width', 200, 'display.max_columns', 20):
        print(results['metrics'][['metric_no', 'metric', 'value', 'm1_value']].to_string(index=False))


if __name__ == '__main__':
    main()
