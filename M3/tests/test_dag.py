"""The DAG's shape, checked the way Airflow loads it. Runs with Airflow's own Python, in the stack:

    docker compose exec airflow-scheduler python /opt/kestrel/M3/tests/test_dag.py

It checks: the DAG imports without errors; it has exactly the brief's stages, in order, as one chain;
the stream and analytics stage is the task group stream_analytics (ids stream_analytics.<task>);
every task retries, with a delay; every task runs in the Kestrel environment; nothing uses XCom.
"""
from airflow.models import DagBag
from airflow.operators.python import ExternalPythonOperator

EXPECTED = [
    'ingest', 'validate', 'clean_integrate', 'warehouse_load',
    'stream_analytics.create_topics', 'stream_analytics.replay',
    'stream_analytics.consume', 'stream_analytics.spark_analyses',
    'metrics', 'dashboard_prep', 'checks',
]

bag = DagBag(include_examples=False)
assert not bag.import_errors, bag.import_errors
dag = bag.get_dag('kestrel_pipeline')
assert dag is not None, 'no DAG kestrel_pipeline'
print('1. the DAG imports without errors')

order = [task.task_id for task in dag.topological_sort()]
assert order == EXPECTED, order
for before, after in zip(EXPECTED, EXPECTED[1:]):           # one chain: each task waits for the one before
    assert dag.get_task(after).upstream_task_ids == {before}, (after, dag.get_task(after).upstream_task_ids)
print(f'2. {len(order)} tasks in the brief\'s order, one chain: ' + ' > '.join(order))

group = dag.task_group.children['stream_analytics']
assert sorted(group.children) == sorted(t for t in EXPECTED if t.startswith('stream_analytics.')), group.children
print('3. the task group stream_analytics holds create_topics, replay, consume, spark_analyses')

for task in dag.tasks:
    assert isinstance(task, ExternalPythonOperator), task.task_id
    assert task.python.endswith('/opt/kestrel/venv/bin/python'), task.python
    assert task.retries >= 1 and task.retry_delay.total_seconds() > 0, task.task_id
    assert task.do_xcom_push is False, task.task_id
print('4. every task: Kestrel environment, retries with a delay, no XCom')

assert dag.max_active_runs == 1 and dag.schedule_interval is None
print('5. manual trigger only, one run at a time')
print('PASS')
