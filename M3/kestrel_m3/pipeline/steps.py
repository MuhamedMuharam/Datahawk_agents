"""The tasks of the kestrel_pipeline DAG: one function per task.

Each function calls M1/M2 code and hands its result to the next task through files under
output/pipeline/ or through PostgreSQL tables, never through XCom. Airflow runs them in the
Kestrel environment with ExternalPythonOperator (see airflow/dags/kestrel_pipeline.py). By hand,
from M3/ with the environment active:

    python -m kestrel_m3.pipeline.steps ingest
    python -m kestrel_m3.pipeline.steps warehouse_load fail_once=true try_number=1

  ingest            M1 read.load_all()                        9 raw files -> handoff/bronze.pkl
  validate          M2 check_raw_records() (Pydantic door)    -> handoff/door.pkl
  clean_integrate   M1 cleaning, M2 Pandera, M1 integration   -> M2's silver/, canonical, parquet/ + handoff/contracts.pkl
  warehouse_load    M2 load_warehouse(), one transaction      -> the 22 warehouse tables
  create_topics     the raw, curated and rejected topics       -> Kafka
  replay            M2 producer.replay(), to EOS               -> the raw topic, ops.stream_replay
  consume           M2 consumer.run(), to EOS                  -> stream_activity, fact_rejected_record
  spark_analyses    M2 analyses A1-A9, skew, window check      -> analytics_a01 .. a09
  metrics           M2 detection rules, A10, eleven metrics    -> analytics_a10, analytics_metrics
  dashboard_prep    dashboard views refreshed, "data as of"    -> dash_*, ops.pipeline_run
  checks            run-twice test, run-to-run snapshot, reconciliation  -> output/checks/<run>.json
"""
import json
import os
import sys
import time

import pandas as pd
from sqlalchemy import create_engine, text

from .. import config
from kestrel_clean import clean, integrate, read
from kestrel_m2 import config as m2
from kestrel_m2.contracts.quarantine import PipelineHalted, halt_if_too_many
from kestrel_m2.contracts.records import check_raw_records
from kestrel_m2.contracts.tables import check_silver_tables
from kestrel_m2.run_batch import SILVER_TABLES, write_outputs, write_report


class SimulatedFailure(RuntimeError):
    """Raised by warehouse_load when FAIL_ONCE is set, to show a retry (decision O7)."""


# --- hand-off files ---------------------------------------------------------------------------

def save(obj, name):
    """Write handoff/<name>.pkl: to a temporary name first, then renamed, so a task that fails
    halfway never leaves half a file for the next attempt to read."""
    config.HANDOFF_DIR.mkdir(parents=True, exist_ok=True)
    path = config.HANDOFF_DIR / f'{name}.pkl'
    temporary = path.with_suffix('.tmp')
    pd.to_pickle(obj, temporary)
    os.replace(temporary, path)
    print(f'wrote handoff/{path.name} ({path.stat().st_size / 1e6:,.0f} MB)', flush=True)


def load(name):
    path = config.HANDOFF_DIR / f'{name}.pkl'
    if not path.exists():
        raise FileNotFoundError(f'{path} is missing: run the task that writes it first')
    return pd.read_pickle(path)


def engine():
    return create_engine(config.DATABASE_URL)


def ensure_ops(connection):
    """The ops schema (run metadata), created if missing."""
    connection.exec_driver_sql((config.SQL_DIR / 'ops.sql').read_text())


# --- 1-3 · ingest, validate, clean and integrate: M2's run_contracts(), one stage per task -------

def ingest():
    """M1's readers: the 9 raw batch files as bronze frames (raw values, source file and line)."""
    bronze = read.load_all(config.DATA_DIR)
    save(bronze, 'bronze')
    print(f"ingest: {len(bronze)} bronze frames, {len(bronze['activity']):,} activity rows", flush=True)


def validate():
    """M2's door: one Pydantic model per record type; records with a broken shape are rejected."""
    bronze = load('bronze')
    admitted, door_rejects = check_raw_records(bronze, config.DATA_DIR)
    save({'admitted': admitted, 'door_rejects': door_rejects}, 'door')
    print(f'validate: {len(door_rejects):,} records rejected at the door', flush=True)


def clean_integrate():
    """M1's cleaning, M2's Pandera table checks, M1's integration, then M2's output files.
    The same calls, in the same order, as steps 3-6 of M2's run_batch.run_contracts()."""
    bronze, door = load('bronze'), load('door')
    door_rejects = door['door_rejects']
    try:
        cleaned = clean.clean_all(door['admitted'])                                   # 3 clean (M1)
        silver = {name: cleaned[name] for name in SILVER_TABLES}
        try:
            silver, table_rejects, failure_cases = check_silver_tables(silver, bronze)  # 4 check (M2)
        except PipelineHalted as halt:
            halt.rejects = pd.concat([door_rejects, cleaned['rejects'], halt.rejects], ignore_index=True)
            raise
        rejects = pd.concat([door_rejects, cleaned['rejects'], table_rejects], ignore_index=True)
        rejects['source_line'] = rejects.source_line.astype('int64')
        reconciliation = clean.reconcile(bronze, silver, rejects)
        if not reconciliation.ok.all():
            raise PipelineHalted('received != accepted + rejected for some file', rejects, failure_cases)
        halt_if_too_many(reconciliation, rejects)
        silver.update(rejects=rejects, reconciliation=reconciliation, failure_cases=failure_cases)

        integrated = integrate.build_integration(silver)                               # 5 combine (M1)
        canonical = integrated['canonical_activity']
        if not integrate.canonical_checks(canonical, silver, integrated).all():
            raise PipelineHalted('M1 canonical checks failed', rejects, failure_cases)
    except PipelineHalted as halt:
        write_report(config.OUTPUT_DIR, 'halted', halt.rejects, halt.failures, message=str(halt))
        raise

    write_outputs(silver, canonical)                                                   # 6 store (M2)
    save({name: silver[name] for name in ('rejects', 'reconciliation', 'failure_cases')}, 'contracts')
    print(reconciliation.to_string(), flush=True)
    print(f'clean_integrate: {len(canonical):,} canonical rows, {len(rejects):,} rejected', flush=True)


def read_inputs():
    """What warehouse_load needs: the silver tables and canonical activity M2 wrote, plus the
    rejects and reconciliation of this run (handoff/contracts.pkl)."""
    silver = {name: pd.read_parquet(m2.OUTPUT_DIR / 'silver' / f'{name}.parquet') for name in SILVER_TABLES}
    silver.update(load('contracts'))
    canonical = pd.read_parquet(m2.CANONICAL_PATH)
    return silver, canonical


# --- 4 · warehouse load ------------------------------------------------------------------------

def warehouse_load(fail_once='false', try_number='1'):
    """M2's load_warehouse(): every table, one transaction, upserts on natural keys.

    FAIL_ONCE (an Airflow Variable, passed in by the DAG): on the first try only, fail AFTER every
    table has been written inside the transaction and BEFORE the commit, so PostgreSQL rolls the
    whole load back and Airflow's retry has to produce the warehouse from scratch."""
    from kestrel_m2.warehouse.load import load_warehouse, publish_report

    fail = str(fail_once).strip().lower() == 'true' and int(try_number) <= 1     # 0 under 'airflow tasks test'
    silver, canonical = read_inputs()
    db = engine()
    try:
        with db.begin() as connection:
            report, catalogue = load_warehouse(connection, silver, canonical)
            rows = sum(table['count'] for table in report['tables'].values())
            print(f"warehouse_load: {len(report['tables'])} tables, {rows:,} rows written in the transaction "
                  f"(fact_session {report['tables']['fact_session']['count']:,})", flush=True)
            if fail:
                raise SimulatedFailure('FAIL_ONCE is true and this is try 1: failing before the commit, '
                                       'so the whole load is rolled back')
    except SimulatedFailure:
        with db.connect() as connection:
            exists = connection.execute(text("SELECT to_regclass('public.fact_session') IS NOT NULL")).scalar()
            count = connection.execute(text('SELECT count(*) FROM fact_session')).scalar() if exists else 0
        print(f'after the rollback: fact_session holds {count:,} committed rows '
              f'({"table exists" if exists else "the table itself was rolled back"})', flush=True)
        raise
    except PipelineHalted as halt:
        halt.failures.to_csv(config.OUTPUT_DIR / 'warehouse_failures.csv', index=False)
        raise
    finally:
        db.dispose()
    publish_report(report, catalogue)
    print(f"warehouse_load: committed. Checksums of all {len(report['tables'])} tables in warehouse_report.json", flush=True)


# --- 5 · stream_analytics: topics, replay, consumer, Spark -------------------------------------

def create_topics():
    """The raw, curated and rejected topics, 3 partitions each (M2's layout); existing ones are kept."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({'bootstrap.servers': m2.KAFKA_BOOTSTRAP})
    wanted = [NewTopic(topic, num_partitions=m2.KAFKA_PARTITIONS, replication_factor=1) for topic in m2.TOPICS]
    for topic, future in admin.create_topics(wanted, operation_timeout=30).items():
        try:
            future.result()
            print(f'create_topics: created {topic}', flush=True)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            print(f'create_topics: {topic} already exists', flush=True)


def _upsert_replay(row):
    columns = list(row)
    updates = ', '.join(f'{c} = EXCLUDED.{c}' for c in columns if c != 'run_id')
    statement = text(f"INSERT INTO ops.stream_replay ({', '.join(columns)}) VALUES ({', '.join(':' + c for c in columns)}) "
                     f'ON CONFLICT (run_id) DO UPDATE SET {updates}')
    db = engine()
    try:
        with db.begin() as connection:
            ensure_ops(connection)
            connection.execute(statement, row)
    finally:
        db.dispose()


def replay(run_id='manual'):
    """M2's producer: stream_events.json into the raw topic at STREAM_RATE messages a second, then EOS."""
    from kestrel_m2.streaming.producer import replay as produce

    started = pd.Timestamp.now(tz='UTC')
    sent = produce(m2.STREAM_RATE)
    _upsert_replay(dict(run_id=run_id, replay_started=started, replay_finished=pd.Timestamp.now(tz='UTC'),
                        messages_sent=sent))


def consume(run_id='manual'):
    """M2's consumer: read the raw topic to EOS, decide every message, write, then commit offsets.
    Events an earlier run already wrote are skipped, so the warehouse does not change."""
    from kestrel_m2.streaming.consumer import Warehouse, run

    counts, reasons = run()
    db = engine()
    try:
        curated, rejected, in_file = Warehouse(db).reconcile()
    finally:
        db.dispose()
    _upsert_replay(dict(run_id=run_id, consume_finished=pd.Timestamp.now(tz='UTC'), messages_read=counts['read'],
                        decided=json.dumps(dict(reasons)), already_in_warehouse=counts['already in the warehouse'],
                        curated_total=curated, rejected_total=rejected, events_in_file=in_file))
    if curated + rejected != in_file:
        raise RuntimeError(f'stream incomplete: {curated:,} curated + {rejected:,} rejected != {in_file:,} events')
    print(f'consume: {curated:,} curated + {rejected:,} rejected = {in_file:,} events of stream_events.json', flush=True)


def spark_analyses():
    """M2's Spark analyses A1-A9, the skew measurement and plans, and the window-function check."""
    from kestrel_m2.analytics import dataframe_analyses as df_api, run, sql_analyses

    started = time.perf_counter()
    spark = run.session()
    frames = run.load_views(spark)
    mismatches = run.check_views(frames)
    if mismatches:
        raise RuntimeError(f'Spark and PostgreSQL disagree on row counts: {mismatches}')
    results = {name: getattr(df_api, name)(spark) for name in ('a01', 'a02', 'a03', 'a04', 'a05')}
    results.update({name: spark.sql(query) for name, query in sql_analyses.SQL.items()})
    results = {name: run.to_pandas(frame) for name, frame in results.items()}
    print('analyses: ' + ', '.join(f'{n.upper()} {len(r):,}' for n, r in results.items()), flush=True)
    report = run.skew(spark)
    print(f"skew: {report['hottest_agent']['agent_id']} has {report['hottest_agent']['share']:.1%} of tool calls", flush=True)
    print(f'window check: A4 window == self-join on {run.check_window_bonus(spark):,} rows', flush=True)
    run.persist_all(results)
    print(f'spark_analyses: {len(results)} tables persisted in {time.perf_counter() - started:.0f} s', flush=True)


def metrics():
    """M2's detection rules, A10 (the one place incident_labels.csv is read) and the eleven metrics."""
    from kestrel_m2.analytics import metrics as m2_metrics, run, sql_analyses

    spark = run.session()
    run.load_views(spark)
    sql_analyses.detection(spark)
    labels = pd.read_csv(m2.DATA_DIR / 'incident_labels.csv')
    a10, _ = sql_analyses.score_with_labels(spark, labels)
    a10 = run.to_pandas(a10)
    pricing = pd.read_parquet(m2.OUTPUT_DIR / 'silver' / 'model_pricing.parquet')
    for column in ('effective_from', 'effective_to'):
        pricing[column] = pricing[column].dt.tz_convert('UTC').dt.tz_localize(None)
    values = m2_metrics.compute(spark, a10, pricing)
    run.persist_all({'a10': a10, 'metrics': values})
    with pd.option_context('display.width', 200, 'display.max_columns', 20):
        print(values[['metric_no', 'metric', 'value', 'm1_value']].to_string(index=False), flush=True)


# --- 6-7 · dashboard prep and checks ---------------------------------------------------------

def dashboard_prep(run_id='manual'):
    from .dashboard_prep import run
    run(run_id)


def checks(run_id='manual'):
    from .checks import run
    run(run_id)


STEPS = ('ingest', 'validate', 'clean_integrate', 'warehouse_load', 'create_topics', 'replay', 'consume',
         'spark_analyses', 'metrics', 'dashboard_prep', 'checks')

if __name__ == '__main__':
    step, *pairs = sys.argv[1:] or ['--help']
    if step not in STEPS:
        sys.exit(__doc__)
    globals()[step](**dict(pair.split('=', 1) for pair in pairs))
