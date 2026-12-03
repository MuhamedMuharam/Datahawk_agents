"""kestrel_pipeline: the whole Kestrel pipeline (M1 + M2) as one Airflow DAG.

    ingest >> validate >> clean_integrate >> warehouse_load
      >> stream_analytics [create_topics >> replay >> consume >> spark_analyses]
      >> metrics >> dashboard_prep >> checks

Every task calls one function of kestrel_m3.pipeline.steps, which calls the existing M1/M2 code. The tasks run
in the Kestrel environment (/opt/kestrel/venv: M1 and M2's pinned packages) through
ExternalPythonOperator, because Airflow 2.10 needs SQLAlchemy < 2.0 and M2 is built on 2.0. They hand
data to each other through files (output/pipeline/) and tables, never through XCom.

Trigger it from the UI (http://localhost:8080) or:
    docker compose exec airflow-scheduler airflow dags trigger kestrel_pipeline
Fail-and-retry test: set the Variable FAIL_ONCE to true; warehouse_load then fails on its first try,
just before its commit, and the retry loads the warehouse again.
"""
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import ExternalPythonOperator
from airflow.utils.task_group import TaskGroup

KESTREL_PYTHON = os.environ.get('KESTREL_PYTHON', '/opt/kestrel/venv/bin/python')

default_args = {
    'owner': 'datahawk',
    'retries': 2,
    'retry_delay': timedelta(seconds=30),
    'do_xcom_push': False,          # nothing goes through XCom: files and tables only
}


def run_step(step, arguments):
    """Runs inside the Kestrel environment, so the imports are here (Airflow copies only this function).
    No **kwargs: Airflow would fill them with its whole template context."""
    from kestrel_m3.pipeline import steps
    getattr(steps, step)(**arguments)


def stage(step, **kwargs):
    """One task = one kestrel_m3.pipeline.steps function, run in the Kestrel environment."""
    return ExternalPythonOperator(task_id=step, python=KESTREL_PYTHON, python_callable=run_step,
                                  op_kwargs={'step': step, 'arguments': kwargs}, expect_airflow=False)


with DAG(
    dag_id='kestrel_pipeline',
    description='Kestrel M1 + M2 pipeline: ingest to checks',
    start_date=pendulum.datetime(2026, 12, 1, tz='UTC'),
    schedule=None,                  # runs when triggered
    catchup=False,
    max_active_runs=1,              # two runs at once would load the same warehouse together
    default_args=default_args,
    tags=['kestrel', 'm3'],
) as dag:
    ingest = stage('ingest')
    validate = stage('validate')
    clean_integrate = stage('clean_integrate')
    warehouse_load = stage('warehouse_load',
                           fail_once="{{ var.value.get('FAIL_ONCE', 'false') }}",
                           try_number='{{ ti.try_number }}')

    with TaskGroup('stream_analytics') as stream_analytics:
        (stage('create_topics') >> stage('replay', run_id='{{ run_id }}')
         >> stage('consume', run_id='{{ run_id }}') >> stage('spark_analyses'))

    metrics = stage('metrics')
    dashboard_prep = stage('dashboard_prep', run_id='{{ run_id }}')
    checks = stage('checks', run_id='{{ run_id }}')

    ingest >> validate >> clean_integrate >> warehouse_load >> stream_analytics >> metrics >> dashboard_prep >> checks
