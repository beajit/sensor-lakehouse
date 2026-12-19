# Sensor Lakehouse on Kubernetes

A small but complete, production-style data platform for **streaming geospatial sensor data**,
running locally on Kubernetes (kind):

**Kafka → Spark Structured Streaming → Apache Iceberg on MinIO → Trino**, with
**lakeFS** for versioned ML training datasets and **OpenLineage / Marquez** for lineage.

A simulated fleet of survey vehicles around Bremen streams position, IMU, environment and battery
telemetry (plus occasional synthetic camera frames). The pipeline validates, de-duplicates and
stores the data in a medallion layout, keeps tables healthy with automated maintenance, and publishes
reproducible train/validation datasets whose exact source snapshot can always be recovered.

```mermaid
flowchart LR
    SIM[Sensor simulator<br/>25 vehicles, fault injection] -- JSON --> K[(Kafka<br/>sensor.telemetry)]
    SIM -- PNG frames --> RAW[(MinIO<br/>raw-media)]
    K --> SS[Spark Structured Streaming<br/>parse · validate · dedupe]
    SS --> B[(bronze.telemetry_raw)]
    SS --> S[(silver.telemetry)]
    SS --> Q[(quality.telemetry_rejected)]
    S --> G[Spark batch: gold] --> GT[(gold.vehicle_hourly)]
    S --> E[Spark batch: export] --> L[(lakeFS<br/>sensor-datasets)]
    subgraph Iceberg on MinIO via REST catalog
      B
      S
      Q
      GT
    end
    T[Trino] --> S & GT & Q
    SS & G & E -.->|OpenLineage| M[Marquez]
```

## What it demonstrates

| Area | Implementation |
|---|---|
| Lakehouse & object storage | Iceberg v2 tables on S3-compatible MinIO, REST catalog, ZSTD Parquet, metadata cleanup |
| Storage layout | Partitioning by `days(event_ts)` + `bucket(8, vehicle_id)`, sort order on `geohash6, event_ts` for spatial data skipping |
| Streaming ingestion | Kafka (KRaft) → Spark Structured Streaming, checkpointed, bounded `maxOffsetsPerTrigger` |
| Idempotency | Bronze append (at-least-once audit log); silver `MERGE … WHEN NOT MATCHED` on `event_id` (duplicates and retries absorbed) |
| Data quality | Declarative rules (schema version, nulls, ranges, geofence, late/future events); rejected rows keep **all** violated rule names |
| Unstructured data | Camera frames as binaries in object storage, referenced by `frame_uri` metadata in Iceberg; lifecycle rule on the bucket |
| Lifecycle & cost | Compaction, manifest rewrite, snapshot expiry and orphan-file removal on a schedule |
| ML data provisioning | Deterministic hash-based train/validation split; Iceberg **tag** pins the source snapshot; lakeFS **commit** + manifest version the files |
| Lineage | OpenLineage Spark listener → Marquez (Kafka/Iceberg/lakeFS datasets and jobs) |
| SQL & geospatial analytics | Trino on the same catalog: `ST_Distance`, metadata tables (`$snapshots`, `$files`, `$partitions`), time travel by tag |
| Platform & delivery | Kubernetes manifests via Kustomize, CronJobs, init-container dependency checks, GitHub Actions (lint, tests, kubeconform, image builds) |

## Quick start

Prerequisites: Docker (≥ 10 GB RAM / 4 CPUs assigned), [kind](https://kind.sigs.k8s.io/), kubectl, make.

```bash
make up          # kind cluster + build/load images + deploy + wait (first run ~10-15 min)
make status      # pods, jobs, cronjobs
make logs        # watch micro-batches: received / rejected per batch
make ui          # port-forward MinIO, Trino, lakeFS, Marquez, Spark UI
```

After a few minutes of streaming:

```bash
make gold                                        # build hourly aggregates now (also runs every 15 min)
make export DATASET=vibration-anomaly VERSION=v1 # publish a versioned training dataset to lakeFS
make maintenance                                 # compaction + snapshot expiry (also runs every 2 h)
make smoke                                       # end-to-end checks
make trino                                       # interactive SQL, see sql/trino_queries.sql
make down                                        # delete the cluster
```

| UI | URL | Login |
|---|---|---|
| MinIO console | http://localhost:9001 | `lakehouse-admin` / `lakehouse-admin-secret` |
| lakeFS | http://localhost:8000 | `AKIAIOSFOLQUICKSTART` / `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY` |
| Marquez (lineage) | http://localhost:3000 | – |
| Trino | http://localhost:8080 | any user name |
| Spark UI (streaming) | http://localhost:4040 | – |

Credentials are demo values for a local cluster only (see `k8s/secrets.yaml`).

## Reproducing a training dataset

```sql
-- Trino: exact source data of dataset v1, even after compaction and snapshot expiry
SELECT count(*) FROM silver.telemetry FOR VERSION AS OF 'ds_vibration_anomaly_v1';
```

In lakeFS, branch `ds-vibration-anomaly-v1` (merged into `main`) holds
`datasets/vibration-anomaly/v1/split=train|validation/*.parquet` and `manifest.json`. The commit metadata
records the Iceberg snapshot id, tag, row counts and code version (git SHA baked into the image).

## Repository layout

```
jobs/                     PySpark jobs (baked into the Spark image)
  streaming_ingest.py     Kafka -> bronze / silver / quarantine
  build_gold.py           hourly aggregates, idempotent day-level overwrite
  table_maintenance.py    compaction, snapshot expiry, orphan cleanup
  export_training_dataset.py  Iceberg tag + lakeFS branch/commit + manifest
  common/                 config, schema, DQ rules, table DDL, geohash, lakeFS client
simulator/                Kafka producer with fault injection and frame upload
docker/                   Spark and simulator images
k8s/                      Kustomize base (all services) + on-demand export job
sql/trino_queries.sql     analytics, DQ, geospatial, metadata and time-travel queries
tests/                    unit tests incl. Spark tests: simulator -> schema -> DQ rules
docs/                     architecture decisions, runbook
```

## Tests

```bash
pip install -r requirements-dev.txt
ruff check . && pytest      # Spark tests need Java 17 (skipped automatically without Java)
```

## Scope and honest limitations

This is a single-node learning and demonstration environment, not a production deployment. Spark runs in
local mode inside pods, Kafka has one broker, the Iceberg catalog uses SQLite, and there is no
authentication between services. [docs/architecture.md](docs/architecture.md) explains each choice and what
would change for production (Spark Operator, Strimzi, HA catalog, GitOps, secrets management, network policies).

## Pinned versions

Spark 3.5.1 · Iceberg 1.6.1 · Kafka 3.7.0 · Trino 450 · lakeFS 1.38.0 · Marquez 0.49.0 · OpenLineage 1.23.0 ·
MinIO RELEASE.2024-10-13. Versions were pinned when the project was written; if an image tag is no longer
available, bump it in `k8s/` or `docker/` and re-run the tests.

## License

MIT
