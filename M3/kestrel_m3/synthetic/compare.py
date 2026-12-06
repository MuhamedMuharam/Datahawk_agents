"""The synthetic day against the real data: Lab 10's scorecard (real, synthetic, tolerance, ok) and the id leak check.

    python -m kestrel_m3.synthetic.compare --seed 42     -> output/synthetic/scorecard_seed_42.csv

The real facts come from the warehouse (100,000 sessions over 60 days); the synthetic ones from the
pack the generator wrote (output/synthetic/seed_<n>/), read back the way M1 would find it.
"""
import argparse

import numpy as np
import pandas as pd

from .. import config
from .generate import OUT, REAL, _query

BUSY = range(7, 19)                    # 07:00-18:59 UTC, the busy part of the day


def tvd(a, b):
    """Total variation distance between two shares: 0 the same mix, 1 nothing in common."""
    a, b = a.align(b, fill_value=0)
    return float((a - b).abs().sum() / 2)


def real_facts():
    s = _query("""SELECT agent_id, task_category, extract(hour FROM started_at)::int AS hour, started_at::date AS day,
                         terminal_status, tool_attempts FROM fact_session WHERE started_at IS NOT NULL""")
    return facts(s, days=s.day.nunique())


def synthetic_facts(folder):
    a = pd.read_parquet(folder / 'agent_activity.parquet',
                        columns=['session_id', 'event_type', 'event_time', 'agent_id', 'task_category'])
    start = a[a.event_type.eq('session.start')].set_index('session_id')
    terminal = a[a.event_type.isin(['session.end', 'session.error'])].set_index('session_id').event_type
    s = pd.DataFrame({'agent_id': start.agent_id, 'task_category': start.task_category,
                      'hour': pd.to_datetime(start.event_time).dt.hour, 'terminal_status': terminal,
                      'tool_attempts': a[a.event_type.eq('tool.call')].groupby('session_id').size()
                      .reindex(start.index, fill_value=0)})
    return facts(s, days=1)


def facts(s, days):
    per_hour = s.hour.value_counts().reindex(range(24), fill_value=0)
    ended = s[s.terminal_status.isin(['session.end', 'session.error'])]
    return {'sessions per day': len(s) / days,
            'per_hour': per_hour / days,
            'share started 07-18 UTC': per_hour[list(BUSY)].sum() / per_hour.sum(),
            'agents': s.agent_id.value_counts(normalize=True),
            'tasks': s.task_category.value_counts(normalize=True),
            'tool calls per session': s.tool_attempts.mean(),
            'error rate (sessions that ended)': (ended.terminal_status == 'session.error').mean()}


def shared_ids(folder):
    """Ids of the synthetic pack that also appear in the real pack: must be none."""
    real = pd.read_parquet(REAL / 'agent_activity.parquet', columns=['event_id', 'session_id'])
    syn = pd.read_parquet(folder / 'agent_activity.parquet', columns=['event_id', 'session_id'])
    real_flows = pd.read_csv(REAL / 'network_flows.csv', usecols=['flow_id']).flow_id
    syn_flows = pd.read_csv(folder / 'network_flows.csv', usecols=['flow_id']).flow_id
    return {'session_id': len(set(real.session_id) & set(syn.session_id)),
            'event_id': len(set(real.event_id) & set(syn.event_id)),
            'flow_id': len(set(real_flows) & set(syn_flows))}


def scorecard(seed, real=None):
    folder = OUT / f'seed_{seed}'
    real = real or real_facts()
    syn = synthetic_facts(folder)
    leaks = shared_ids(folder)
    rows = [
        ('sessions per day', real['sessions per day'], syn['sessions per day'], 0.05 * real['sessions per day']),
        ('share started 07-18 UTC', real['share started 07-18 UTC'], syn['share started 07-18 UTC'], 0.03),
        ('hour shape: r with the real hours', 1.0,
         float(np.corrcoef(real['per_hour'], syn['per_hour'])[0, 1]), 0.10),
        ('agent mix: distance from the real (TVD)', 0.0, tvd(real['agents'], syn['agents']), 0.05),
        ('task-category mix: distance from the real (TVD)', 0.0, tvd(real['tasks'], syn['tasks']), 0.05),
        ('tool calls per session', real['tool calls per session'], syn['tool calls per session'],
         0.10 * real['tool calls per session']),
        ('error rate (sessions that ended)', real['error rate (sessions that ended)'],
         syn['error rate (sessions that ended)'], 0.015),
        *[(f'{name} shared with the real data', 0, n, 0) for name, n in leaks.items()],
    ]
    card = pd.DataFrame(rows, columns=['fact', 'real', 'synthetic', 'tolerance']).set_index('fact')
    card['ok'] = (card.synthetic - card.real).abs() <= card.tolerance + 1e-12
    card.to_csv(OUT / f'scorecard_seed_{seed}.csv')
    return card


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--seed', type=int, default=42)
    args = parser.parse_args(argv)
    card = scorecard(args.seed)
    with pd.option_context('display.float_format', '{:,.4f}'.format, 'display.width', 200):
        print(card)
    print(f"\nseed {args.seed}: {card.ok.sum()} of {len(card)} facts within tolerance "
          f"-> {(OUT / f'scorecard_seed_{args.seed}.csv').relative_to(config.M3_DIR).as_posix()}")


if __name__ == '__main__':
    main()
