# Runbook / troubleshooting

## Resource requirements
The full stack needs roughly 9–10 GB of memory. On Docker Desktop, assign at least 10 GB and 4 CPUs.
To save memory, scale down what you are not using, e.g.
`kubectl -n lakehouse scale deploy/trino deploy/marquez-web --replicas=0`.

## Pods stuck in `ErrImagePull` for `sensor-lakehouse/*`
The local images were not loaded into kind. Run `make images load`, then
`kubectl -n lakehouse rollout restart deploy/spark-streaming-ingest deploy/sensor-simulator`.

## A public image tag cannot be pulled
Versions are pinned. Bump the tag in the corresponding manifest under `k8s/` (or `docker/spark/Dockerfile`
for Spark jars) and redeploy.

## Kafka broker crash-loops with odd property errors
Check that `enableServiceLinks: false` is still set on the Kafka pod. Otherwise Kubernetes injects
`KAFKA_PORT=tcp://…`, which the image maps to a broker property.

## Streaming job: no rows in silver
1. `make logs` and look for `[batch N] received=…`. If nothing appears, check the simulator:
   `kubectl -n lakehouse logs deploy/sensor-simulator`.
2. If everything lands in quarantine, inspect the reasons with Trino (see `sql/trino_queries.sql`, query 2).
   A common cause is clock skew between hosts, which triggers `future_event_ts` / `event_too_late`.
3. Iceberg commit errors: check `kubectl -n lakehouse logs deploy/iceberg-rest`.

## Resetting the streaming checkpoint
Only do this intentionally. The job then re-reads Kafka from the earliest offset. Silver stays
duplicate-free thanks to the MERGE; bronze will receive duplicates.
```bash
kubectl -n lakehouse scale deploy/spark-streaming-ingest --replicas=0
kubectl -n lakehouse delete pvc spark-checkpoints
kubectl apply -k k8s/
```

## lakeFS export fails with region / bucket errors
lakeFS must not try to discover the bucket region on MinIO
(`LAKEFS_BLOCKSTORE_S3_DISCOVER_BUCKET_REGION=false`). Also check that the `lakefs-data` bucket exists
(`kubectl -n lakehouse logs job/minio-init`).

## No lineage in Marquez
Check that the Spark logs mention `OpenLineageSparkListener` and that Marquez is ready. Lineage can be
switched off for debugging with the env var `OPENLINEAGE_DISABLED=true` on a Spark pod.

## Too many small files / slow queries
```sql
SELECT count(*), avg(file_size_in_bytes) FROM silver."telemetry$files";
```
Run `make maintenance`, then compare again.
