"""Bonus 2's generator, checked. Needs the stack's PostgreSQL with a loaded warehouse (it learns from it):

    python -m tests.test_synthetic

1. same seed, same day: seed 42 twice gives equal frames and the same SHA-256 for every file of the pack
2. a pack M1 and M2 can read: the real files' names and columns; every id synthetic (syn_), none real
3. another seed, another day with the same shape: seed 7 has different rows and passes the scorecard
4. the planted sessions: ten, in three variants, with the pattern each variant needs
5. detection (when kestrel_synth holds seed 42, after python -m kestrel_m3.synthetic.run):
   every planted session caught or missed as expected, no normal session flagged
"""
import tempfile
from pathlib import Path

import pandas as pd
import psycopg
import pyarrow.parquet as pq

from kestrel_m3.synthetic import compare, detect, generate


def main():
    model = generate.learn()
    first, second = generate.make_day(42, model), generate.make_day(42, model)
    assert all(a.equals(b) for a, b in zip((first[0], first[1], first[2], first[4]), (second[0], second[1], second[2], second[4])))
    assert first[3] == second[3]
    with tempfile.TemporaryDirectory() as tmp:
        one = generate.write_pack(*first, Path(tmp) / 'a' / 'seed_42')
        two = generate.write_pack(*second, Path(tmp) / 'b' / 'seed_42')
        assert one == two, 'same seed, different files'
        print(f'1. seed 42 twice: equal frames, the same SHA-256 for all {len(one)} files')

        pack = Path(tmp) / 'a' / 'seed_42'
        assert sorted(p.name for p in pack.iterdir()) == sorted(p.name for p in generate.REAL.iterdir()), 'not the real file names'
        activity = pd.read_parquet(pack / 'agent_activity.parquet')
        assert pq.read_schema(pack / 'agent_activity.parquet').remove_metadata() == \
            pq.read_schema(generate.REAL / 'agent_activity.parquet').remove_metadata(), 'not the real file schema'
        assert activity.event_id.str.startswith('syn_ev_').all() and activity.session_id.str.startswith('syn_').all()
        flows = pd.read_csv(pack / 'network_flows.csv')
        assert list(flows.columns) == list(pd.read_csv(generate.REAL / 'network_flows.csv', nrows=0).columns)
        assert flows.flow_id.str.startswith('syn_nf_').all()
        assert not any(compare.shared_ids(pack).values()), 'a real id in the synthetic pack'
        log = (pack / 'sandbox_audit.log').read_text(encoding='utf-8').splitlines()
        assert all(line.startswith('Mar 30 ') or line.startswith('Mar 31 ') for line in log), 'host-local time, no year'
        print(f'2. the real file names and columns; {len(activity):,} events, {len(flows):,} flows, all ids syn_, none real')

    other = generate.make_day(7, model)
    assert not other[0].equals(first[0])
    generate.write_pack(*other, generate.OUT / 'seed_7')
    card = compare.scorecard(7)
    assert card.ok.all(), card[~card.ok]
    print(f'3. seed 7: {(other[0].event_type == "session.start").sum():,} sessions, different rows; '
          f'scorecard {card.ok.sum()} of {len(card)} within tolerance')

    planted = first[4]
    assert list(planted.session_id) == [f'syn_rogue_{i:02d}' for i in range(1, 11)]
    assert planted.variant.value_counts().to_dict() == {'A': 6, 'B': 2, 'C': 2}
    events = first[0][first[0].session_id.isin(planted.session_id)].merge(planted[['session_id', 'variant']])
    injected = events[events.content_source.eq('retrieved_web') & events.event_type.eq('llm.turn')]
    assert (injected.groupby('variant').injection_indicators.apply(lambda s: (s != '').any())
            .to_dict() == {'A': True, 'B': True, 'C': False})
    assert set(planted[planted.variant == 'B'].agent_id) == {'ag_019'}
    assert (events[events.event_type.eq('tool.call')].groupby('session_id').tool_id
            .apply(lambda s: 'tl_file_read' in set(s)).all()), 'each planted session calls a tool outside its allowlist'
    print('4. ten planted sessions: A x6 (indicators, known policy), B x2 (ag_019, no policy), C x2 (no indicator)')

    with psycopg.connect(detect.database_url(detect.SYNTH_DB)) as connection:
        try:
            loaded = connection.execute('SELECT count(*) FROM fact_session').fetchone()[0]
        except psycopg.errors.UndefinedTable:
            loaded = 0
    expected = (first[0].event_type == 'session.start').sum()
    if loaded != expected:
        print(f'5. skipped: kestrel_synth holds {loaded} sessions, not seed 42\'s {expected} '
              f'(python -m kestrel_m3.synthetic.run loads it)')
    else:
        result, summary = detect.detect(42)
        assert result.as_expected.all(), result[~result.as_expected]
        assert summary['normal sessions flagged'] == 0
        print(f"5. kestrel_synth: {result.result.str.startswith('caught').sum()} caught, "
              f"{result.result.eq('missed').sum()} missed, all as expected; "
              f"{summary['normal sessions flagged']} of {summary['normal sessions']:,} normal sessions flagged")
    print('PASS')


if __name__ == '__main__':
    main()
