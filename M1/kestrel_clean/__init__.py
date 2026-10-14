"""Kestrel M1 pipeline: read -> clean -> integrate -> metrics.

Stage modules:
    read       phase 1-2  one loader per file, schema check, profile()
    clean      phase 3    reference data, UTC timestamps, dedup, entity resolution, rejects
    integrate  phase 4    canonical activity table, policy join, SIEM correlation
    metrics    phase 5    the four M1 metrics
    run        end to end, used by `docker compose up`
"""
