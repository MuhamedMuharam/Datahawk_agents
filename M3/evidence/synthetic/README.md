# Bonus 2 evidence

The synthetic test day, written by `python -m kestrel_m3.synthetic.run` on the warehouse of DAG run
`run_4_task3`. Read together in [notebooks/05_synthetic_day.ipynb](../../notebooks/05_synthetic_day.ipynb).

| File | What it shows |
|---|---|
| [run.txt](run.txt) | the whole run: what was learned, same seed twice, another seed, both scorecards, M2's batch, detection |
| [scorecard_seed_42.csv](scorecard_seed_42.csv), [scorecard_seed_7.csv](scorecard_seed_7.csv) | the day against the real data: 10 facts, each with its tolerance; both seeds 10 of 10 |
| [seed_42_sha256.json](seed_42_sha256.json), [seed_7_sha256.json](seed_7_sha256.json) | the SHA-256 of every file in each pack: seed 42 twice gives the same eleven |
| [seed_42_planted.csv](seed_42_planted.csv) | the ground truth: the ten planted sessions, their variant and what the rules should do |
| [seed_42_contracts_report.json](seed_42_contracts_report.json) | M2's contracts report for the pack: 0 of 17,338 synthetic records rejected |
| [detection_seed_42.csv](detection_seed_42.csv) | R1–R3 on every planted session in `kestrel_synth`: A 6 of 6 caught, B and C missed as planted |
| [summary.json](summary.json) | 1,705 sessions, 0 of 1,695 normal sessions flagged, 10 of 10 planted as expected |

The generator: [kestrel_m3/synthetic/](../../kestrel_m3/synthetic/); how it works: [docs/synthetic.md](../../docs/synthetic.md).
