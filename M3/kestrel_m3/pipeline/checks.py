"""The checks task, the last of every DAG run: prove that running the pipeline changed nothing it
should not have, and that nothing was lost.

    python -m kestrel_m3.pipeline.steps checks run_id=manual          what the DAG runs
    python -m kestrel_m3.pipeline.checks snapshot out.json             the current warehouse snapshot, to a file
    python -m kestrel_m3.pipeline.checks compare a.json b.json [--markdown out.md]    two snapshots, table by table

1  M2's run-twice test (M2/tests/test_idempotency.py), unchanged: the pack loaded twice into a
   throwaway schema inside one rolled-back transaction; every table keeps its count and checksum
2  run against run: a snapshot of the live warehouse after this run, compared with the snapshot of
   the previous checked run. Running the whole DAG twice must leave the warehouse unchanged:
     warehouse tables   M2's snapshots(): row count + md5 of every row in key order
     analytics_*        row count + md5 of the rows with floats rounded (Spark's sums of doubles
                        can differ in the last bit from one run to the next). Spark's approximate
                        percentiles (p50/p95, percentile_approx) are left out of the md5 and compared
                        one by one within APPROX_TOLERANCE: they move within their stated error when
                        PostgreSQL returns the same rows in another order
     dash_*             row count
3  reconciliation: per raw batch file, the warehouse received exactly the file's records; for
   stream_events.json, curated + rejected = the events in the file
The report goes to output/checks/<run_id>.json and to ops.pipeline_run. Any difference fails the task.
"""
import argparse
import hashlib
import importlib.util
import json
import re
import sys

import pandas as pd
from sqlalchemy import text

from .. import config
from .dashboard_prep import VIEWS
from .steps import engine, ensure_ops
from kestrel_m2 import config as m2
from kestrel_m2.warehouse.load import snapshots


def run_twice():
    """M2's run-twice test, loaded from its file and run as it is."""
    path = m2.M2_DIR / 'tests' / 'test_idempotency.py'
    spec = importlib.util.spec_from_file_location('m2_test_idempotency', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.run_twice()


def exists(connection, table):
    return connection.execute(text('SELECT to_regclass(:t) IS NOT NULL'), {'t': f'public.{table}'}).scalar()


PERCENTILE = re.compile(r'(?:^|_)p(?:50|95)(?:_|$)')     # p50_duration_s, tokens_in_p95, ...


def rounded_checksum(frame, keys):
    frame = frame.sort_values(list(keys)).reset_index(drop=True)
    for column in frame.select_dtypes('number'):
        frame[column] = frame[column].astype('float64').round(config.ROUND_DECIMALS)
    return hashlib.md5(frame.to_csv(index=False).encode()).hexdigest()


def analytics_snapshot(frame, table, keys):
    """Count and checksum of one analytics_* table; its percentile_approx values kept apart."""
    frame, approximate = frame.copy(), {}
    if table == 'analytics_metrics':                   # one row per value: the percentile rows
        cells = frame.metric.str.contains(PERCENTILE)
        approximate = {f'{n}/{m}': v for n, m, v in frame.loc[cells, ['metric_no', 'metric', 'value']].itertuples(index=False)}
        frame.loc[cells, 'value'] = None
    else:                                              # percentile columns
        names = frame[list(keys)].astype(str).agg('/'.join, axis=1)
        for column in [c for c in frame if PERCENTILE.search(c)]:
            approximate.update({f'{k}/{column}': v for k, v in zip(names, frame[column])})
            frame[column] = None
    approximate = {k: None if pd.isna(v) else float(v) for k, v in approximate.items()}
    return dict(count=len(frame), checksum=rounded_checksum(frame, keys), approximate=approximate)


def same(a, b):
    """Two snapshot entries agree: exactly, except percentile_approx values (within the tolerance)."""
    if a is None or b is None:
        return a == b
    x, y = a.get('approximate', {}), b.get('approximate', {})
    if {k: v for k, v in a.items() if k != 'approximate'} != {k: v for k, v in b.items() if k != 'approximate'}:
        return False
    if set(x) != set(y):
        return False
    return all((x[k] is None and y[k] is None) or (x[k] is not None and y[k] is not None and
               abs(x[k] - y[k]) <= config.APPROX_TOLERANCE * max(abs(x[k]), abs(y[k]))) for k in x)


def snapshot(connection):
    """Row count and checksum of every warehouse, analytics and dashboard table that exists."""
    cursor = connection.connection.driver_connection.cursor()
    result = {'warehouse': snapshots(cursor), 'analytics': {}, 'dashboard': {}}
    # dim_source_file.ingested_at is when this warehouse first saw the file: two clean stacks load
    # at different times. The file's identity (path, size, rows, SHA-256) is what must not change.
    result['warehouse']['dim_source_file']['checksum'] = connection.execute(text("""
        SELECT md5(string_agg(concat_ws('|', source_file_id, path, format, size_bytes, row_count, sha256, is_duplicate),
                              ',' ORDER BY path, sha256)) FROM dim_source_file""")).scalar()
    for table, keys in m2.ANALYTICS_KEYS.items():
        if exists(connection, table):
            frame = pd.read_sql_query(f'SELECT * FROM {table}', connection)
            result['analytics'][table] = analytics_snapshot(frame, table, keys)
    for view in VIEWS:
        if exists(connection, view):
            result['dashboard'][view] = dict(count=connection.execute(text(f'SELECT count(*) FROM {view}')).scalar())
    return result


def differences(before, after):
    """Every table whose count or checksum differs (or exists in only one snapshot)."""
    found = []
    for group in ('warehouse', 'analytics', 'dashboard'):
        for table in sorted(set(before.get(group, {})) | set(after.get(group, {}))):
            a, b = before.get(group, {}).get(table), after.get(group, {}).get(table)
            if not same(a, b):
                brief = lambda e: e and {k: v for k, v in e.items() if k != 'approximate'}
                found.append(f'{table}: {brief(a)} -> {brief(b)}')
    return found


def reconcile(connection):
    """Per raw file: rows in the file = records the warehouse received (accepted + rejected)."""
    batch = connection.execute(text("""
        WITH latest AS (SELECT DISTINCT ON (path) source_file_id, path, row_count
                        FROM dim_source_file ORDER BY path, ingested_at DESC)
        SELECT l.path, l.row_count, sum(q.received_count) AS received, sum(q.rejected_count) AS rejected
        FROM latest l JOIN data_quality_metrics q ON q.source_file_id = l.source_file_id
        GROUP BY l.path, l.row_count ORDER BY l.path""")).mappings().all()
    files = [dict(file=r['path'], in_file=int(r['row_count']), received=int(r['received']),
                  rejected=int(r['rejected']), ok=int(r['received']) == int(r['row_count'])) for r in batch]
    stream = connection.execute(text("""
        SELECT (SELECT count(*) FROM stream_activity) AS curated,
               (SELECT count(*) FROM fact_rejected_record r JOIN dim_source_file f USING (source_file_id)
                WHERE f.path = 'stream_events.json') AS rejected,
               (SELECT max(row_count) - 1 FROM dim_source_file WHERE path = 'stream_events.json') AS in_file"""
    )).mappings().one()
    if stream['curated'] or stream['rejected']:          # the stream has run (EOS is not an event)
        files.append(dict(file='stream_events.json', in_file=int(stream['in_file']),
                          received=int(stream['curated'] + stream['rejected']), rejected=int(stream['rejected']),
                          ok=stream['curated'] + stream['rejected'] == stream['in_file']))
    return files


def run(run_id='manual'):
    problems = []

    print('checks 1/3: M2 run-twice test (throwaway schema, rolled back)', flush=True)
    run_twice()

    db = engine()
    try:
        with db.begin() as connection:
            ensure_ops(connection)
            print('checks 2/3: this run against the previous checked run', flush=True)
            now = snapshot(connection)
            previous = connection.execute(text("""
                SELECT run_id, snapshot FROM ops.pipeline_run
                WHERE status = 'checked' AND run_id <> :run_id ORDER BY checked_at DESC LIMIT 1"""),
                {'run_id': run_id}).mappings().first()
            if previous is None:
                compared = 'first checked run: this snapshot is the baseline'
            else:
                changed = differences(previous['snapshot'], now)
                problems += [f'changed since run {previous["run_id"]}: {c}' for c in changed]
                tables = sum(len(now[g]) for g in now)
                compared = f'identical to run {previous["run_id"]}: {len(changed)} of {tables} tables changed'
            print(f'   {compared}', flush=True)

            print('checks 3/3: reconciliation, per raw file', flush=True)
            files = reconcile(connection)
            for f in files:
                print(f"   {f['file']:28} {f['in_file']:>9,} in the file, {f['received']:>9,} received "
                      f"({f['rejected']:,} rejected) {'OK' if f['ok'] else 'MISMATCH'}", flush=True)
            problems += [f"{f['file']}: {f['received']:,} received of {f['in_file']:,}" for f in files if not f['ok']]

            report = dict(run_id=run_id, run_twice='passed', compared=compared, reconciliation=files, problems=problems)
            connection.execute(text("""
                INSERT INTO ops.pipeline_run (run_id, checked_at, status, snapshot, report)
                VALUES (:run_id, clock_timestamp(), :status, :snapshot, :report)
                ON CONFLICT (run_id) DO UPDATE SET checked_at = EXCLUDED.checked_at, status = EXCLUDED.status,
                    snapshot = EXCLUDED.snapshot, report = EXCLUDED.report"""),
                dict(run_id=run_id, status='failed' if problems else 'checked',
                     snapshot=json.dumps(now), report=json.dumps(report)))
    finally:
        db.dispose()

    config.CHECKS_DIR.mkdir(parents=True, exist_ok=True)
    path = config.CHECKS_DIR / f"{re.sub(r'[^A-Za-z0-9_.-]', '_', run_id)}.json"
    path.write_text(json.dumps(dict(report, snapshot=now), indent=2) + '\n')
    print(f'checks: report written to {path.name}', flush=True)
    if problems:
        raise RuntimeError('checks failed:\n  ' + '\n  '.join(problems))
    print('checks: PASS', flush=True)


# --- the command line: snapshots to files, and their comparison ------------------------------

def compare(a, b, markdown=None, groups=('warehouse', 'analytics', 'dashboard')):
    """Two snapshot files (or check reports, which contain one), table by table, for `groups`."""
    first, second = (json.loads(open(p).read()) for p in (a, b))
    first, second = first.get('snapshot', first), second.get('snapshot', second)
    rows = []
    for group in groups:
        for table in sorted(set(first.get(group, {})) | set(second.get(group, {}))):
            x, y = first.get(group, {}).get(table, {}), second.get(group, {}).get(table, {})
            drift = [abs(x['approximate'][k] - y['approximate'][k]) / max(abs(x['approximate'][k]), 1e-12)
                     for k in set(x.get('approximate', {})) & set(y.get('approximate', {}))
                     if x['approximate'][k] is not None and y['approximate'][k] is not None]
            rows.append(dict(group=group, table=table, count_a=x.get('count'), count_b=y.get('count'),
                             checksum_a=(x.get('checksum') or '')[:12], checksum_b=(y.get('checksum') or '')[:12],
                             percentiles=len(x.get('approximate', {})) or '',
                             max_drift=f'{max(drift):.1e}' if drift else '',
                             equal=same(x or None, y or None)))
    frame = pd.DataFrame(rows)
    print(frame.to_string(index=False))
    print(f"\n{frame.equal.sum()} of {len(frame)} tables equal")
    if markdown:
        with open(markdown, 'w') as out:
            out.write(f'# {a} vs {b}\n\n{frame.equal.sum()} of {len(frame)} tables equal.\n\n')
            out.write('| ' + ' | '.join(frame.columns) + ' |\n|' + '---|' * len(frame.columns) + '\n')
            for row in frame.itertuples(index=False):
                out.write('| ' + ' | '.join('' if v is None else str(v) for v in row) + ' |\n')
    return bool(frame.equal.all())


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('snapshot').add_argument('out')
    cmp = sub.add_parser('compare')
    cmp.add_argument('a')
    cmp.add_argument('b')
    cmp.add_argument('--markdown')
    args = parser.parse_args()
    if args.command == 'snapshot':
        db = engine()
        with db.connect() as connection:
            data = snapshot(connection)
        db.dispose()
        open(args.out, 'w').write(json.dumps(data, indent=2) + '\n')
        print(f'snapshot of {sum(len(v) for v in data.values())} tables written to {args.out}')
    else:
        sys.exit(0 if compare(args.a, args.b, args.markdown) else 1)


if __name__ == '__main__':
    main()
