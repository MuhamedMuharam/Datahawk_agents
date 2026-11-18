# Phase 0 local verification

Verified on 18 November 2026 with Docker Desktop on macOS.

| Check | Observed result |
|---|---|
| Compose configuration and shared-image regression | Passed; one builder for the shared Python image |
| Python image unit tests | 4 passed |
| PostgreSQL integration test in the Python image | Passed; 18 natural keys, exact rejection enum, repeat DDL preserves rows, invalid reason rejected; test changes rolled back |
| PostgreSQL / Kafka / Spark services | All healthy |
| Adminer | Running on localhost:8081 |
| kafka-init / pipeline / producer / consumer / analytics | All exited with code 0 |
| Warehouse setup | 21 empty tables: 18 dimensions/facts/aggregates and 3 policy bridges |
| Kafka topic layout | 3 topics, each with 3 partitions and replication factor 1 |
| Kafka laptop listener | Python client connected through localhost:9092 |
| M1 rebuild and canonical validation | 1,156,592 rows; generated under M2/output/m1/ |
| Spark Connect canonical read | 1,156,592 rows; UTC timestamp min/max scan passed |
| Spark PostgreSQL JDBC connector | SELECT 1 returned 1 |
| Spark Kafka connector | Batch read succeeded; raw topic contained 0 records |
| Timestamp compatibility | Regression verifies lossless ns → us conversion and failure on submicrosecond values |

The connector probes used the same container images and Compose configuration
as the setup jobs. No hold-out stream events were published and no labels were
used. The warehouse remains empty until Phase 2; this is not the full-load
idempotency test. Producer/consumer jobs only check topic readiness until Phase 5.

The first build exposed a shared-image tagging race; only `pipeline` now builds
the common image. The first Spark read exposed unsupported nanosecond Parquet
timestamps; setup now writes a lossless microsecond copy and leaves M1 untouched.
Both fixes have regression checks.

Teammates still need to run the README on their own laptops. Their environments
and the later milestone phases were not verified here.
