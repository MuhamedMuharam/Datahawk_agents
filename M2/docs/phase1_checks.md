# Phase 1 verification

Verified on 18 November 2026 with Python 3.12 locally and in the M2 Docker image.

| Check | Observed result |
|---|---|
| Automated suite | 28 tests passed locally and in Docker |
| Demonstration notebook | All 7 code cells executed; no error outputs |
| Real raw pack through Pydantic, M1 cleaning and Pandera | Passed |
| Every source reconciles | received = accepted + rejected |
| Accepted activity | 925,450 rows |
| Canonical output | 1,154,989 rows |
| Rejected output | 12,916 records, each with one closed-enum reason and provenance |
| Door failures | 1,492 records already rejected by M1 |
| New strict cross-column failures | 1,603 tool calls whose finish precedes their event time |
| Renamed-column fixture | Structural halt, exit 2; no accepted output |
| Malformed-timestamp fixture | 2 of 20 quarantined; >5% halt, exit 2 |
| Duplicate-batch fixture | All 40 copies quarantined; halt, exit 2 |
| Exactly 5% bad rows | Remaining rows accepted, bad row quarantined |
| Threshold mutation | Changing >5% to >=5% in an isolated code copy makes the boundary test fail |
| M1 files | No edits by Phase 1; the pre-existing walkthrough notebook change was preserved |

The review regressions additionally prove that out-of-range epoch milliseconds
become MALFORMED_TIMESTAMP, malformed identifier types remain serializable while
the original value survives in raw_payload, removing a session start cannot leave
its children accepted, and warehouse contracts reject values prohibited by the
PostgreSQL DDL. Both invalid values and renamed key columns in policy children
halt the bundle rather than changing permissions.

Docker's PostgreSQL, Kafka and Spark health checks passed. All setup jobs exited
successfully; Spark read the validated 1,154,989-row canonical file. Kafka jobs
still perform readiness checks only, pending Phase 5. The warehouse data load and
its run-twice check remain Phase 2.

The executed notebook and generated output/contracts_report.json,
reconciliation.csv and contract_failures.csv contain the detailed evidence.
Fixture-run evidence is isolated under output/contract_demos/.
