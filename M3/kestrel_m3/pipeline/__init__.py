"""Task 1: the pipeline as Airflow runs it.

    steps.py           one function per task of the DAG kestrel_pipeline (airflow/dags/)
    dashboard_prep.py  the dashboard_prep task: refresh the dash_* views, record "data as of"
    checks.py          the checks task: run-twice test, run against run, reconciliation
    sql/ops.sql        run metadata (ops.pipeline_run, ops.stream_replay)
    sql/dashboard.sql  the dash_* materialized views the dashboard reads
"""
