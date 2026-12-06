"""Bonus 2 from start to finish, and its evidence.

    python -m kestrel_m3.synthetic.run          (about a minute; needs the stack's PostgreSQL with a loaded warehouse)

1  generate seed 42, twice: the same frames and the same SHA-256 for every file of the pack
2  generate seed 7: different rows, the same shape (its scorecard)
3  the scorecard of seed 42 against the real data, and no id shared with the real pack
4  M2's batch on seed 42 into kestrel_synth, then R1-R3: caught or missed for every planted session
5  copies the results to evidence/synthetic/
"""
import json
import shutil
import tempfile
from pathlib import Path

import pandas as pd

from .. import config
from . import compare, detect, generate

EVIDENCE = config.M3_DIR / 'evidence' / 'synthetic'


def main():
    out = []

    def say(text=''):
        print(text, flush=True)
        out.append(text)

    model = generate.learn()
    say(f'learned from the warehouse: {model["days"]} days, {sum(model["rate"].sum()):,.1f} sessions a day over '
        f'{len(model["tenants"])} tenants; {len(model["version"])} agent versions in force on {generate.DAY:%d %b %Y}')

    say('\n== 1 · same seed, same day ' + '=' * 60)
    first, second = generate.make_day(42, model), generate.make_day(42, model)
    frames_equal = all(a.equals(b) for a, b in zip((first[0], first[1], first[2], first[4]),
                                                   (second[0], second[1], second[2], second[4]))) and first[3] == second[3]
    hashes = generate.write_pack(*first, generate.OUT / 'seed_42')
    with tempfile.TemporaryDirectory() as tmp:
        again = generate.write_pack(*second, Path(tmp) / 'seed_42')
    say(f'seed 42 twice: frames equal {frames_equal}; every file the same SHA-256: {hashes == again}')
    for name, digest in hashes.items():
        say(f'  {name:<24} {digest}')
    assert frames_equal and hashes == again

    say('\n== 2 · another seed ' + '=' * 67)
    other = generate.make_day(7, model)
    generate.write_pack(*other, generate.OUT / 'seed_7')
    count = lambda day: (day[0].event_type == 'session.start').sum()
    say(f'seed 7: {count(other):,} sessions, {len(other[0]):,} events (seed 42: {count(first):,}, {len(first[0]):,}); '
        f'rows differ: {not other[0].equals(first[0])}')

    say('\n== 3 · the scorecards ' + '=' * 65)
    real = compare.real_facts()
    cards = {seed: compare.scorecard(seed, real) for seed in (42, 7)}
    table = pd.concat({f'seed {s}': c for s, c in cards.items()}, axis=1)
    table = table.drop(columns=[('seed 7', 'real'), ('seed 7', 'tolerance')])
    with pd.option_context('display.float_format', '{:,.4f}'.format, 'display.width', 250, 'display.max_columns', 20):
        say(table.to_string())
    for seed, card in cards.items():
        say(f'seed {seed}: {card.ok.sum()} of {len(card)} within tolerance')

    say('\n== 4 · validate and detect (seed 42, database kestrel_synth) ' + '=' * 25)
    batch = detect.run_batch(42)
    say('\n'.join(line for line in batch.splitlines() if line.startswith(('Door', 'Tables', 'Contracts', 'Warehouse'))))
    result, summary = detect.detect(42)
    with pd.option_context('display.width', 250, 'display.max_colwidth', 100):
        say(result[['session_id', 'variant', 'agent_id', 'expected', 'result', 'as_expected', 'reason']].to_string(index=False))
    say(f"loaded {summary['sessions loaded']:,} sessions; normal sessions flagged: {summary['normal sessions flagged']} "
        f"of {summary['normal sessions']:,}")
    say(f'{result.as_expected.sum()} of {len(result)} planted sessions as expected')

    EVIDENCE.mkdir(parents=True, exist_ok=True)
    for name in ('scorecard_seed_42.csv', 'scorecard_seed_7.csv', 'detection_seed_42.csv', 'seed_42_planted.csv',
                 'seed_42_sha256.json', 'seed_7_sha256.json'):
        shutil.copy2(generate.OUT / name, EVIDENCE / name)
    shutil.copy2(generate.OUT / 'seed_42_m2' / 'contracts_report.json', EVIDENCE / 'seed_42_contracts_report.json')
    (EVIDENCE / 'summary.json').write_text(json.dumps({**summary, 'planted as expected': int(result.as_expected.sum()),
                                                       'same seed same files': hashes == again}, indent=2) + '\n')
    (EVIDENCE / 'run.txt').write_text('\n'.join(out) + '\n', encoding='utf-8')
    print(f'\nsaved evidence/synthetic/')
    assert all(card.ok.all() for card in cards.values()) and result.as_expected.all()
    assert summary['normal sessions flagged'] == 0


if __name__ == '__main__':
    main()
