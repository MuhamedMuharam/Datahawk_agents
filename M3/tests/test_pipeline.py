"""The pieces of the DAG's tasks that need no database: the hand-off files and the snapshot comparison.
From M3/, with the environment active:

    python -m tests.test_pipeline

The database parts (the load, the run-twice test, the reconciliation) are exercised by the DAG itself:
its checks task runs them on every run.
"""
import json
import tempfile
from pathlib import Path

import pandas as pd

from kestrel_m3 import config
from kestrel_m3.pipeline import checks, steps

# 1. A hand-off file is written under a temporary name and renamed: what the next task reads is
#    always a complete file, and it round-trips exactly (raw values of mixed types included).
with tempfile.TemporaryDirectory() as folder:
    config.HANDOFF_DIR = Path(folder)
    frames = {'raw': pd.DataFrame({'mixed': ['1', 2, None, '2026-02-30T10:00:00Z']})}
    steps.save(frames, 'bronze')
    assert [p.name for p in Path(folder).iterdir()] == ['bronze.pkl'], 'no temporary file may stay behind'
    assert steps.load('bronze')['raw'].equals(frames['raw'])
    try:
        steps.load('door')
        raise AssertionError('a missing hand-off file must stop the task')
    except FileNotFoundError:
        pass
print('1. hand-off files: written whole, read back exactly, a missing one stops the task')

# 2. Snapshots: any change in a count or checksum is reported, nothing else is.
before = {'warehouse': {'fact_session': {'count': 3, 'checksum': 'a'}}, 'analytics': {}, 'dashboard': {'dash_session': {'count': 3}}}
same = json.loads(json.dumps(before))
assert checks.differences(before, same) == []
changed = json.loads(json.dumps(before))
changed['warehouse']['fact_session']['checksum'] = 'b'
changed['dashboard']['dash_stream'] = {'count': 0}
assert len(checks.differences(before, changed)) == 2
print('2. snapshot comparison: equal snapshots pass, a changed checksum and a new table are both reported')

# 3. Analytics are compared rounded: a change in the 15th digit is not a change, one in the 4th is.
a = pd.DataFrame({'key': [2, 1], 'value': [0.1 + 0.2, 1.0]})
b = pd.DataFrame({'key': [1, 2], 'value': [1.0, 0.3]})
c = pd.DataFrame({'key': [1, 2], 'value': [1.0, 0.3004]})
assert checks.rounded_checksum(a, ['key']) == checks.rounded_checksum(b, ['key'])
assert checks.rounded_checksum(a, ['key']) != checks.rounded_checksum(c, ['key'])
print(f'3. analytics checksums: row order and float noise ignored, real changes caught ({config.ROUND_DECIMALS} decimals)')

# 4. Spark's approximate percentiles move a little between runs on the same data (the row order
#    PostgreSQL returns changes after upserts): they are compared within the tolerance, everything
#    else in the table stays exact. These are the two values that moved between our first two runs.
metrics = lambda p50, p95, rate: pd.DataFrame({'metric_no': [1, 2, 2], 'metric': ['success_rate', 'p50_duration_s', 'p95_duration_s'],
                                               'value': [rate, p50, p95]})
key = ('metric_no', 'metric')
run_1 = checks.analytics_snapshot(metrics(17.646, 39.544, 0.925055), 'analytics_metrics', key)
run_2 = checks.analytics_snapshot(metrics(17.643, 39.549, 0.925055), 'analytics_metrics', key)
assert run_1['approximate'] == {'2/p50_duration_s': 17.646, '2/p95_duration_s': 39.544}
assert checks.same(run_1, run_2), 'percentiles within 0.1% are the same result'
assert not checks.same(run_1, checks.analytics_snapshot(metrics(17.646, 41.0, 0.925055), 'analytics_metrics', key))
assert not checks.same(run_1, checks.analytics_snapshot(metrics(17.646, 39.544, 0.925056), 'analytics_metrics', key))
a02 = lambda p95: pd.DataFrame({'agent_type': ['research'], 'hour_band': ['00-05'], 'sessions': [10], 'p95_duration_s': [p95]})
assert checks.same(checks.analytics_snapshot(a02(30.0), 'a02', ('agent_type', 'hour_band')),
                   checks.analytics_snapshot(a02(30.01), 'a02', ('agent_type', 'hour_band')))
print(f'4. percentiles: equal within {config.APPROX_TOLERANCE:.1%}, a larger move or any other changed value is reported')

# 5. The compare command reads check reports and plain snapshots alike.
with tempfile.TemporaryDirectory() as folder:
    first, second = Path(folder, 'a.json'), Path(folder, 'b.json')
    first.write_text(json.dumps({'run_id': 'x', 'snapshot': before}))
    second.write_text(json.dumps(same))
    assert checks.compare(first, second, Path(folder, 'out.md')) is True
    assert '2 of 2 tables equal' in Path(folder, 'out.md').read_text()
print('5. compare: a check report against a snapshot, written as a Markdown table')
print('PASS')
