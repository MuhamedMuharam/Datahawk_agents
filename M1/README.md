# M1: Sources, containers, cleaning

Due Monday 19 October 2026, 23:59. Covers Labs 1 to 3.

Planned layout (filled in as we build it):

```
M1/
  notebooks/01_profile.ipynb   profiling: what is wrong, before fixing anything
  kestrel_clean/               reusable cleaning module (functions, not notebook cells)
  output/                      canonical activity table + rejects table
  docs/data_dictionary.md      null, timezone, entity-resolution, dedup, correlation policies
  docs/data_quality.md         each problem, how detected, what we decided
  docs/metrics.md              the four M1 metrics with their policies
  docker-compose.yml           PostgreSQL + Adminer
```

Run instructions will go here once the pipeline exists, and must work from a clean clone.
