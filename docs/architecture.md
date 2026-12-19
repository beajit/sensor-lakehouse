# Architecture and design decisions

This document records *why* the platform looks the way it does, which trade-offs were made, and what
would change in a production environment.

## 1. Data flow

1. **Simulator** produces JSON telemetry per vehicle to Kafka topic `sensor.telemetry` (key = `vehicle_id`,
   so ordering is preserved per vehicle within a partition). About 3% of records carry injected faults,
   about 1% are re-sent duplicates. Every 200th reading uploads a synthetic PNG frame to `s3://raw-media/`.
2. **Spark Structured Streaming** (`streaming_ingest.py`) reads micro-batches every 15 s and, inside
   `foreachBatch`:
   - appends raw payloads to **bronze**,
   - parses them against the versioned schema contract, evaluates all data-quality rules,
   - inserts valid, de-duplicated rows into **silver** via `MERGE`,
   - appends rejected rows with their violated rules to **quality.telemetry_rejected**.
3. **Gold** (`build_gold.py`, CronJob) recomputes hourly per-vehicle / per-geohash5 aggregates.
4. **Export** (`export_training_dataset.py`, on demand) materialises a labelled, split ML dataset into lakeFS.
5. **Maintenance** (`table_maintenance.py`, CronJob) compacts and cleans all tables.
6. **Trino** serves interactive SQL on the same Iceberg catalog; **Marquez** receives OpenLineage events.

## 2. Key decisions

### Open table format: Apache Iceberg with a REST catalog
- ACID commits on object storage, schema and partition evolution, hidden partitioning, time travel,
  branches/tags, and multiple engines (Spark writes, Trino reads) on one copy of the data.
- The REST catalog decouples engines from the metastore implementation. For the demo it is backed by
  SQLite on a PVC; production would use an HA catalog (Apache Polaris, Nessie, Gravitino, or JDBC on HA Postgres).
- Iceberg's `S3FileIO` talks to MinIO directly. Hadoop S3A is used only for the lakeFS gateway.

### Medallion layout and delivery semantics
- **Bronze** is an append-only audit log of raw payloads. It allows replay and re-parsing after bug fixes
  without depending on Kafka retention. It is at-least-once by design: a retried micro-batch may append twice.
- **Silver** is effectively exactly-once. `MERGE … WHEN NOT MATCHED THEN INSERT` on `event_id` absorbs
  producer duplicates and batch retries. An insert-only MERGE does not rewrite existing files, so it costs
  about as much as an append.
- The MERGE condition is bounded to the same window as the `event_too_late` rule (48 h). This lets
  Iceberg prune target files instead of scanning the whole table, and it keeps the two rules consistent:
  anything older is rejected rather than risking an undetected duplicate.

### Partitioning and file layout (storage vs. compute trade-off)
- `days(event_ts)` matches the dominant access pattern (time ranges) and keeps partitions large.
- `bucket(8, vehicle_id)` spreads writes and enables per-vehicle pruning without one partition per vehicle.
- **No geohash partition.** Partitioning by fine spatial cells would explode the number of small files.
  Instead the table is *sorted* by `geohash6, event_ts`, so Parquet/Iceberg min/max statistics allow
  spatial data skipping inside each partition. Compaction (`rewrite_data_files`) restores the sort order
  and target file size (128 MB) after many small streaming commits.
- ZSTD compression gives a good ratio/CPU trade-off for numeric telemetry.

### Data quality
- Rules are declarative Spark SQL predicates (`jobs/common/quality_rules.py`), unit-tested against
  simulator output in `tests/test_quality_rules.py`.
- Every violated rule is stored, not just a boolean. This turns "why are 3% of records missing?" into
  a `GROUP BY reason` query and speeds up root-cause analysis.
- Geospatial validity is checked twice: physically valid coordinates, then an operating-area geofence.

### Unstructured data (images, video, point clouds)
- Binaries stay in object storage with a deterministic key layout (`frames/<vehicle>/<day>/<event_id>.png`).
  The lakehouse stores only metadata and the URI. Queries then filter on metadata first and fetch
  binaries only when needed, which keeps compute close to small data.
- A bucket lifecycle rule demonstrates retention. In production, frames would transition to a cold tier,
  and expiry would be coordinated with the metadata tables to avoid dangling URIs.

### Reproducible ML datasets
- The export pins the silver snapshot with an **Iceberg tag** (`RETAIN 365 DAYS`). Tagged snapshots
  survive `expire_snapshots`, so the source data can always be re-read with `VERSION AS OF '<tag>'`.
- The materialised files go to a **lakeFS branch**, are committed with metadata (snapshot id, tag, row
  counts, code version), and merged into `main`. ML consumers read immutable commit references.
- The train/validation split is `pmod(xxhash64(event_id), 10) < 8`. It is deterministic and stable under
  re-export, and it is independent of file order or partitioning.

### Lineage
- The OpenLineage Spark listener emits run/job/dataset events to Marquez for every Spark job. Batch jobs
  produce complete input/output lineage. Streaming lineage coverage depends on the OpenLineage version.

### Kubernetes
- All components run as plain Deployments/StatefulSets via Kustomize, so every manifest is readable and
  validated in CI with `kubeconform -strict`.
- `enableServiceLinks: false` is set on every pod. Images such as `apache/kafka` and Marquez read
  configuration from environment variables whose names collide with injected service-link variables
  (`KAFKA_PORT`, `MARQUEZ_PORT`).
- The streaming Deployment uses `replicas: 1` and the `Recreate` strategy, so two writers never share
  a checkpoint.
- Jars are baked into the Spark image at build time, not fetched with `--packages` at runtime. Pods
  therefore start without internet access, which matters for air-gapped and edge environments.

## 3. What would change for production

| Area | Demo | Production |
|---|---|---|
| Spark | local mode in a pod | Spark Operator / native Spark-on-K8s with executors, dynamic allocation |
| Kafka | 1 broker, plaintext | Strimzi, ≥3 brokers, TLS + SASL/OAuth, Schema Registry with compatibility rules |
| Catalog | REST + SQLite | HA catalog with access control (Polaris/Nessie), backups |
| Object storage | single MinIO pod | distributed, erasure-coded S3 storage, versioning, replication |
| Secrets | plain Secret in Git | External Secrets / Vault / SOPS |
| Deployment | `kubectl apply -k` | GitOps (Argo CD / Flux), Helm or Kustomize overlays per environment |
| Infrastructure | kind | Terraform/OpenTofu for clusters, storage and networking |
| Security | none between services | NetworkPolicies, OIDC (e.g. Keycloak), least-privilege S3 policies, image signing |
| Observability | logs | Prometheus metrics (consumer lag, batch duration, DQ rejection rate), alerting |
| Edge / disconnected | – | store-and-forward at the edge (local Kafka/MQTT buffer), MirrorMaker 2 or replication on reconnect, idempotent merge as above |

## 4. Known limitations
- Bronze can contain duplicates after batch retries (by design, see above).
- The Python geohash UDF is simple but slower than a native expression. At higher volumes it would move
  to a Scala UDF or a library such as Apache Sedona.
- `remove_orphan_files` is conservative (3-day threshold) to avoid deleting files of in-flight commits.
