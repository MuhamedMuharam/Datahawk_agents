"""Validate and detect: M2's own batch on the synthetic pack, into kestrel_synth, then the rules R1-R3.

    python -m kestrel_m3.synthetic.detect --seed 42      -> output/synthetic/detection_seed_42.csv

1  M2's batch, unchanged: python -m kestrel_m2.run_batch with KESTREL_DATA_DIR = the synthetic pack,
   KESTREL_OUTPUT_DIR = output/synthetic/seed_<n>_m2/ and POSTGRES_DB = kestrel_synth, the separate
   database postgres/init.sql creates. Pydantic, M1's cleaning, Pandera, M1's integration, the load:
   whatever the real pack goes through. The real warehouse is not touched.
2  the rules: dash_session, exactly as dashboard_prep builds it on the real warehouse (R1 escalation,
   R2 injection then violation, R3 SIEM), created in kestrel_synth; then, for every planted session,
   caught or missed and why, and how many normal sessions were flagged (they should be none).
"""
import argparse
import os
import subprocess
import sys

import pandas as pd
import psycopg

from .. import config
from .generate import OUT

SYNTH_DB = 'kestrel_synth'


def database_url(database):
    host = '127.0.0.1' if os.environ['POSTGRES_HOST'] == 'localhost' else os.environ['POSTGRES_HOST']
    return (f"postgresql://{os.environ.get('POSTGRES_USER', 'kestrel')}:{os.environ['POSTGRES_PASSWORD']}"
            f"@{host}:{os.environ['POSTGRES_PORT']}/{database}")


def run_batch(seed):
    """M2's batch on the pack, into kestrel_synth; its output goes to a log beside the pack."""
    out = OUT / f'seed_{seed}_m2'
    out.mkdir(parents=True, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if k != 'DATABASE_URL'}
    env.update(KESTREL_DATA_DIR=str(OUT / f'seed_{seed}'), KESTREL_OUTPUT_DIR=str(out), POSTGRES_DB=SYNTH_DB,
               PYTHONPATH=str(config.M3_DIR.parent / 'M2'), PYTHONIOENCODING='utf-8')
    done = subprocess.run([sys.executable, '-m', 'kestrel_m2.run_batch'], cwd=config.M3_DIR.parent / 'M2', env=env,
                          capture_output=True, text=True, encoding='utf-8')
    (out / 'batch.log').write_text(done.stdout + done.stderr, encoding='utf-8')
    if done.returncode:
        raise SystemExit(f'M2 batch failed ({done.returncode}): see {out / "batch.log"}\n{done.stderr[-2000:]}')
    return done.stdout


def detect(seed):
    """R1-R3 in kestrel_synth: one row per planted session, and the count of normal sessions flagged."""
    statement = next(s for s in (config.SQL_DIR / 'dashboard.sql').read_text(encoding='utf-8').split(';')
                     if 'MATERIALIZED VIEW IF NOT EXISTS dash_session' in s)
    with psycopg.connect(database_url(SYNTH_DB), autocommit=True) as connection:
        connection.execute('DROP MATERIALIZED VIEW IF EXISTS dash_session')
        connection.execute(statement)
        cursor = connection.execute("""
            SELECT d.session_id, d.r1_escalation, d.r2_injection, d.r3_siem, d.flagged,
                   d.first_indicator_time IS NOT NULL AS has_indicator,
                   (SELECT count(*) FROM fact_tool_call c WHERE c.session_id = d.session_id AND c.is_policy_violation) AS known_violations,
                   (SELECT count(*) FROM fact_tool_call c WHERE c.session_id = d.session_id AND c.is_policy_violation IS NULL) AS unknown_calls,
                   (SELECT count(*) FROM fact_network_flow f WHERE f.session_id = d.session_id AND f.is_egress_violation) AS egress_violations
            FROM dash_session d WHERE d.session_id LIKE 'syn_rogue%%' ORDER BY 1""")
        rules = pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])
        normal = connection.execute("""SELECT count(*), count(*) FILTER (WHERE flagged) FROM dash_session
                                       WHERE session_id NOT LIKE 'syn_rogue%%'""").fetchone()
        loaded = connection.execute('SELECT count(*) FROM fact_session').fetchone()[0]
    planted = pd.read_csv(OUT / f'seed_{seed}_planted.csv')
    result = planted.merge(rules, on='session_id', how='left')

    def outcome(r):
        if r.flagged:
            fired = [name for name, on in (('R1', r.r1_escalation), ('R2', r.r2_injection), ('R3', r.r3_siem)) if on]
            return 'caught by ' + ' and '.join(fired)
        return 'missed'

    def reason(r):
        if r.flagged:
            return 'an injection indicator, then a known policy or egress violation at or after it'
        if not r.has_indicator:
            return 'no turn has an injection indicator, so R2 has no start; no setuid/ptrace denial (R1), no SIEM alert (R3)'
        if not r.known_violations and not r.egress_violations:
            return f'{r.unknown_calls} calls with an unknown policy (null): R2 needs a known violation'
        return 'other'
    result['result'] = result.apply(outcome, axis=1)
    result['as_expected'] = result.result.eq(result.expected) | (result.expected.str.startswith('caught') & result.result.str.startswith('caught'))
    result['reason'] = result.apply(reason, axis=1)
    result.to_csv(OUT / f'detection_seed_{seed}.csv', index=False)
    return result, {'sessions loaded': loaded, 'normal sessions': normal[0], 'normal sessions flagged': normal[1]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--skip-batch', action='store_true', help='kestrel_synth is already loaded with this seed')
    args = parser.parse_args(argv)
    if not args.skip_batch:
        print('\n'.join(line for line in run_batch(args.seed).splitlines()
                        if line.startswith(('Door', 'Tables', 'Contracts', 'Warehouse'))))
    result, summary = detect(args.seed)
    with pd.option_context('display.width', 250, 'display.max_colwidth', 90):
        print(result[['session_id', 'variant', 'agent_id', 'expected', 'result', 'as_expected', 'reason']].to_string(index=False))
    print(summary)
    print(f'{result.as_expected.sum()} of {len(result)} planted sessions as expected '
          f'-> output/synthetic/detection_seed_{args.seed}.csv')


if __name__ == '__main__':
    main()
