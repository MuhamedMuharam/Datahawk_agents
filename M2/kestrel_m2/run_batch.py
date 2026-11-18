"""Lab 4 contracts -> M1 cleaning -> Lab 5 warehouse and SQL aggregates."""
import argparse
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
from sqlalchemy import create_engine

from . import config
from .contracts.door import read_batch, write_quarantine, json_value
from .contracts.zones import clean_batch, PipelineHalted, enforce
from .contracts.schemas import curated_schema, batch_gate


def prepare_input(table=None):
    """Write a lossless Spark-compatible copy; validation belongs to the caller."""
    if table is None:
        table = pq.read_table(config.M1_CANONICAL_PATH)
    config.BOOTSTRAP_CANONICAL_PATH.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, config.BOOTSTRAP_CANONICAL_PATH,
                   coerce_timestamps='us', allow_truncated_timestamps=False)
    return config.BOOTSTRAP_CANONICAL_PATH


def run_contracts():
    from kestrel_clean import integrate, clean
    original, admitted, door_rejects = read_batch(config.DATA_DIR, config.QUARANTINE_DIR)
    print(f'Door: {len(door_rejects):,} records quarantined; cleaning admitted records with M1.', flush=True)
    silver = clean_batch(original, admitted, door_rejects, config.QUARANTINE_DIR)
    if not clean.silver_checks(silver).all():
        raise PipelineHalted('M1 silver invariants failed', silver['rejects'])
    integrated = integrate.build_integration(silver)
    canonical = integrated['canonical_activity']
    if not integrate.canonical_checks(canonical, silver, integrated).all():
        raise PipelineHalted('Canonical integration invariants failed', silver['rejects'])
    # Publish only after every source and cross-table invariant has passed.
    prepare_input(pa.Table.from_pandas(canonical, preserve_index=False))
    target = config.OUTPUT_DIR / 'silver'
    target.mkdir(parents=True, exist_ok=True)
    for name, frame in silver.items():
        if name not in ('rejects','log','reconciliation','contract_failures'):
            frame.to_parquet(target / f'{name}.parquet', index=False)
    silver['rejects'].to_parquet(config.OUTPUT_DIR / 'rejected_records.parquet', index=False)
    silver['reconciliation'].to_csv(config.OUTPUT_DIR / 'reconciliation.csv', index_label='source_file')
    silver['contract_failures'].to_csv(config.OUTPUT_DIR / 'contract_failures.csv', index=False)
    report = dict(status='passed', door_rejected=len(door_rejects), canonical_rows=len(canonical),
                  rejected_rows=len(silver['rejects']),
                  sources=silver['reconciliation'].reset_index(names='source_file').to_dict('records'),
                  rejection_reasons=silver['rejects'].reason.value_counts().to_dict())
    (config.OUTPUT_DIR / 'contracts_report.json').write_text(json.dumps(json_value(report), indent=2) + '\n')
    print(silver['reconciliation'].to_string(), flush=True)
    print(f'Contracts passed: {len(canonical):,} canonical rows; {len(silver["rejects"]):,} rejected.', flush=True)
    return silver, canonical


def check_fixture(path, quarantine_dir):
    """Exercise the same curated gate as the pipeline on deliberately broken input."""
    frame = pd.read_parquet(path)
    accepted, rejected, failures = enforce(curated_schema('activity'), frame, Path(path).name, 'event_id')
    enforce(batch_gate('event_time_utc'), accepted, Path(path).name)
    write_quarantine(rejected, quarantine_dir, [Path(path).name])
    return len(accepted)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--no-db', action='store_true', help='validate and write files without touching PostgreSQL')
    parser.add_argument('--check-fixture', type=Path, help='validate one curated activity fixture; no warehouse writes')
    args = parser.parse_args()
    report_dir = (config.OUTPUT_DIR / 'contract_demos' / args.check_fixture.stem
                  if args.check_fixture else config.OUTPUT_DIR)
    quarantine_dir = report_dir / 'quarantine'
    stage = 'contracts'
    report_dir.mkdir(parents=True, exist_ok=True)
    try:
        if args.check_fixture:
            print(f'Fixture passed: {check_fixture(args.check_fixture, quarantine_dir)} accepted rows')
            return
        silver, canonical = run_contracts()
        if not args.no_db:
            from .warehouse.load import load_warehouse, publish_report
            stage = 'warehouse'
            quarantine_dir = report_dir / 'warehouse_quarantine'
            engine = create_engine(config.DATABASE_URL)
            try:
                with engine.begin() as connection:
                    report, catalogue = load_warehouse(connection, silver, canonical)
            finally:
                engine.dispose()
            publish_report(report, catalogue)
            print('Warehouse committed: all 21 tables validated and loaded.')
    except PipelineHalted as error:
        write_quarantine(error.rejects, quarantine_dir)
        failure_file = 'contract_failures.csv' if stage == 'contracts' else 'warehouse_failures.csv'
        error.failures.to_csv(report_dir / failure_file, index=False)
        (report_dir / f'{stage}_report.json').write_text(json.dumps({
            'status': 'halted', 'message': str(error), 'quarantined': len(error.rejects)}, indent=2) + '\n')
        parser.exit(2, f'HALTED: {error}\n')


if __name__ == '__main__':
    main()
