"""The batch pipeline: 9 raw files -> contracts -> M1 cleaning -> canonical -> warehouse.

    python -m kestrel_m2.run_batch                  everything, including PostgreSQL
    python -m kestrel_m2.run_batch --no-db          contracts only, writes files
    python -m kestrel_m2.run_batch --check-broken-input broken_inputs/renamed_column.parquet

It reads ONLY the 9 raw batch files in kestrel-telemetry-pack-v1/ (config.DATA_DIR).
Everything else (silver tables, canonical activity, quarantine) is produced here:

    step 1  read      M1  kestrel_clean.read.load_all()        9 raw files -> bronze frames
    step 2  door      M2  contracts.records.check_raw_records() Pydantic, one record at a time
    step 3  clean     M1  kestrel_clean.clean.clean_all()      bronze -> silver (= curated)
    step 4  check     M2  contracts.tables.check_silver_tables() Pandera, one table at a time
    step 5  combine   M1  kestrel_clean.integrate.build_integration()  silver -> canonical
    step 6  store     M2  warehouse.storage.write_partitioned()  canonical -> Parquet, one folder per day
    step 7  load      M2  warehouse.load.load_warehouse()      canonical + silver -> PostgreSQL

Output (all under M2/output/):
    silver/<table>.parquet          the 14 checked silver tables
    canonical_activity.parquet      one row per accepted event (microsecond UTC, for Spark)
    parquet/activity/event_date=<day>/   the same rows plus event_date, partitioned by day (DuckDB)
    quarantine/<file>.csv           every rejected record: file, line, id, reason, raw payload
    quarantine/pandera_failure_cases.csv   Pandera's failure report, one row per failed check
    contracts_report.json           counts per file (received = accepted + rejected), reasons
A halted run exits with code 2 and writes only the quarantine and the report.
"""
import argparse
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine

from kestrel_clean import clean, integrate, read
from . import config
from .contracts.quarantine import MAX_INVALID_SHARE, PipelineHalted, halt_if_too_many, write_quarantine
from .contracts.records import check_raw_records
from .contracts.tables import Activity, check_silver_tables, check_table, fill_known
from .warehouse.storage import write_partitioned

SILVER_TABLES = ['tenants', 'agents', 'tools', 'tool_aliases', 'model_pricing',
                 'policies', 'policy_tools', 'policy_egress', 'policy_ports', 'policy_fs',
                 'activity', 'network_flows', 'sandbox_audit', 'siem_alerts']


def run_contracts(data_dir=None):
    """Steps 1-5. Returns (silver, canonical); silver also holds 'rejects' and 'reconciliation'."""
    data_dir = Path(data_dir or config.DATA_DIR)

    # Step 1 - read the 9 raw files with M1's readers (raw values, plus source_file/line).
    bronze = read.load_all(data_dir)

    # Step 2 - the door: one Pydantic model per record type.
    admitted, door_rejects = check_raw_records(bronze, data_dir)
    print(f'Door: {len(door_rejects):,} records rejected', flush=True)

    # Step 3 - M1's cleaning on the admitted records (it rejects some records itself).
    cleaned = clean.clean_all(admitted)
    silver = {name: cleaned[name] for name in SILVER_TABLES}

    # Step 4 - the table checks: one Pandera schema per silver table.
    try:
        silver, table_rejects, failure_cases = check_silver_tables(silver, bronze)
    except PipelineHalted as halt:
        halt.rejects = pd.concat([door_rejects, cleaned['rejects'], halt.rejects], ignore_index=True)
        raise
    print(f'Tables: {len(table_rejects):,} rows quarantined', flush=True)

    # Nothing may disappear: per raw file, received = accepted + rejected.
    rejects = pd.concat([door_rejects, cleaned['rejects'], table_rejects], ignore_index=True)
    rejects['source_line'] = rejects.source_line.astype('int64')
    reconciliation = clean.reconcile(bronze, silver, rejects)
    if not reconciliation.ok.all():
        raise PipelineHalted('received != accepted + rejected for some file', rejects, failure_cases)
    halt_if_too_many(reconciliation, rejects)
    silver.update(rejects=rejects, reconciliation=reconciliation, failure_cases=failure_cases)

    # Step 5 - M1's integration: one canonical row per accepted event.
    integrated = integrate.build_integration(silver)
    canonical = integrated['canonical_activity']
    if not integrate.canonical_checks(canonical, silver, integrated).all():
        raise PipelineHalted('M1 canonical checks failed', rejects, failure_cases)

    write_outputs(silver, canonical)
    print(reconciliation.to_string(), flush=True)
    print(f'Contracts passed: {len(canonical):,} canonical rows; {len(rejects):,} rejected.', flush=True)
    return silver, canonical


def write_outputs(silver, canonical):
    """Only called after every check has passed. Includes step 6, the partitioned Parquet."""
    out = config.OUTPUT_DIR
    (out / 'silver').mkdir(parents=True, exist_ok=True)
    for name in SILVER_TABLES:
        silver[name].to_parquet(out / 'silver' / f'{name}.parquet', index=False)
    write_for_spark(canonical, config.CANONICAL_PATH)
    files = write_partitioned()                                                # step 6
    print(f'Parquet: {files} files, one per day, in {config.PARQUET_ACTIVITY_DIR.relative_to(out).as_posix()}/', flush=True)
    write_report(out, 'passed', silver['rejects'], silver['failure_cases'], silver['reconciliation'])


def write_for_spark(frame, path):
    """Spark reads microseconds; the write fails rather than silently dropping nanoseconds."""
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), path,
                   coerce_timestamps='us', allow_truncated_timestamps=False)


def write_report(folder, status, rejects, failure_cases, reconciliation=None, message=None):
    """contracts_report.json + the quarantine folder (also written when the run halts)."""
    write_quarantine(rejects, folder / 'quarantine')
    failure_cases.to_csv(folder / 'quarantine' / 'pandera_failure_cases.csv', index=False)
    report = dict(status=status, message=message, rejected=len(rejects),
                  reasons=rejects.reason.value_counts().to_dict())
    if reconciliation is not None:
        report['files'] = reconciliation.reset_index(names='source_file').to_dict('records')
    (folder / 'contracts_report.json').write_text(json.dumps(report, indent=2, default=str) + '\n')


def reference_tables(data_dir):
    """The small reference tables (tenants, pricing, agents, tools), read and cleaned by M1."""
    log = clean.StepLog()
    tenants = clean.clean_tenants(read.read_tenants(data_dir), log)
    pricing = clean.clean_model_pricing(read.read_model_pricing(data_dir), log)
    policies = clean.clean_policies(read.read_policies(data_dir), log)
    agents, _ = clean.clean_agents(read.read_agents(data_dir), tenants, policies['policies'], pricing, log)
    tools, _, _ = clean.clean_tools(read.read_tools(data_dir), log)
    return dict(tenants=tenants, model_pricing=pricing, agents=agents, tools=tools)


def check_broken_input(path, folder):
    """Run one deliberately broken silver activity file through the Activity table check."""
    frame = pd.read_parquet(path)
    fill_known(reference_tables(config.DATA_DIR))
    accepted, failed, cases = check_table('activity', Activity, frame)
    rejects = frame.loc[list(failed)].assign(reason=pd.Series(failed))
    rejects = clean.make_rejects(rejects, rejects.reason, 'event_id')
    if len(failed) > MAX_INVALID_SHARE * len(frame):
        counts = pd.Series(failed).value_counts().to_dict()
        raise PipelineHalted(f'{path.name}: {len(failed)} of {len(frame)} rows invalid (>5%): {counts}', rejects, cases)
    write_report(folder, 'passed', rejects, cases)
    return len(accepted)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--no-db', action='store_true', help='stop after the contracts; no PostgreSQL')
    parser.add_argument('--check-broken-input', type=Path, help='check one broken activity file, nothing else')
    args = parser.parse_args()
    folder = config.OUTPUT_DIR / 'broken_inputs' / args.check_broken_input.stem if args.check_broken_input else config.OUTPUT_DIR
    folder.mkdir(parents=True, exist_ok=True)
    try:
        if args.check_broken_input:
            print(f'Passed: {check_broken_input(args.check_broken_input, folder)} rows accepted')
            return
        silver, canonical = run_contracts()
    except PipelineHalted as halt:
        write_report(folder, 'halted', halt.rejects, halt.failures, message=str(halt))
        parser.exit(2, f'HALTED: {halt}\n')
    if args.no_db:
        return
    from .warehouse.load import load_warehouse, publish_report
    engine = create_engine(config.DATABASE_URL)
    try:
        with engine.begin() as connection:   # one transaction: all 22 tables or none
            report, catalogue = load_warehouse(connection, silver, canonical)
    except PipelineHalted as halt:            # rolled back; the contract outputs stay as they are
        halt.failures.to_csv(config.OUTPUT_DIR / 'warehouse_failures.csv', index=False)
        parser.exit(2, f'HALTED: {halt}\n')
    finally:
        engine.dispose()
    publish_report(report, catalogue)
    rows = sum(table['count'] for table in report['tables'].values())
    print(f"Warehouse committed: {len(report['tables'])} tables, {rows:,} rows.")

if __name__ == '__main__':
    main()
