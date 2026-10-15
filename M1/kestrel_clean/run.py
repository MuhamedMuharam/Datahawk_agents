"""End to end: read -> clean -> (integrate -> metrics, phases 4-5) -> write -> load.

    python -m kestrel_clean.run            from M1/, writes output/ and loads Postgres
    python -m kestrel_clean.run --no-db    files only

This is what the `pipeline` service in docker-compose.yml runs.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from . import clean, config, read

# Silver frames written to output/silver/ and loaded as silver_<name>.
SILVER_TABLES = [
    "tenants", "agents", "tools", "tool_aliases", "model_pricing",
    "policies", "policy_tools", "policy_egress", "policy_ports", "policy_fs",
    "activity", "network_flows", "sandbox_audit", "siem_alerts",
]


def _say(message: str, started: float) -> None:
    print(f"[{time.perf_counter() - started:6.1f}s] {message}", flush=True)


def write_outputs(silver: dict[str, pd.DataFrame], output_dir: Path = config.OUTPUT_DIR) -> None:
    silver_dir = output_dir / "silver"
    silver_dir.mkdir(parents=True, exist_ok=True)
    for name in SILVER_TABLES:
        silver[name].to_parquet(silver_dir / f"{name}.parquet", index=False)
    silver["rejects"].to_parquet(output_dir / "rejected_records.parquet", index=False)
    silver["log"].to_csv(output_dir / "clean_log.csv", index=False)
    silver["reconciliation"].to_csv(output_dir / "reconciliation.csv", index_label="source_file")


def _copy_insert(table, conn, keys, data_iter) -> None:
    """pandas.to_sql method using Postgres COPY: much faster than INSERTs for ~1M rows."""
    name = f'"{table.schema}"."{table.name}"' if table.schema else f'"{table.name}"'
    columns = ", ".join(f'"{k}"' for k in keys)
    with conn.connection.cursor() as cursor:
        with cursor.copy(f"COPY {name} ({columns}) FROM STDIN") as copy:
            for row in data_iter:
                copy.write_row(row)


def load_postgres(silver: dict[str, pd.DataFrame], database_url: str = config.DATABASE_URL) -> None:
    engine = create_engine(database_url)
    tables = {f"silver_{name}": silver[name] for name in SILVER_TABLES}
    tables["fact_rejected_record"] = silver["rejects"]
    for table, frame in tables.items():
        frame.to_sql(table, engine, if_exists="replace", index=False, method=_copy_insert, chunksize=50_000)
    with engine.connect() as conn:
        for table in tables:
            n = conn.execute(text(f'select count(*) from "{table}"')).scalar_one()
            assert n == len(tables[table]), f"{table}: {n} rows in Postgres, {len(tables[table])} expected"


def main(argv: list[str] | None = None) -> dict[str, pd.DataFrame]:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--no-db", action="store_true", help="write files only, skip loading Postgres")
    args = parser.parse_args(argv)
    started = time.perf_counter()

    _say(f"reading {config.DATA_DIR}", started)
    bronze = read.load_all()
    _say(f"read {sum(len(f) for f in bronze.values()):,} bronze rows", started)

    silver = clean.clean_all(bronze)
    checks = clean.silver_checks(silver)
    if not checks.all():
        raise SystemExit(f"silver checks failed:\n{checks[~checks]}")
    _say(f"cleaned: {len(silver['activity']):,} activity rows accepted, {len(silver['rejects']):,} records rejected", started)
    print(silver["reconciliation"].to_string(), flush=True)

    # Phase 4: canonical = integrate.build_canonical(silver)
    # Phase 5: metrics.*

    write_outputs(silver)
    _say(f"wrote {config.OUTPUT_DIR}", started)
    if not args.no_db:
        load_postgres(silver)
        _say("loaded Postgres", started)
    return silver


if __name__ == "__main__":
    main()
