#!/usr/bin/env bash
# Usage: run-job.sh <job.py> [job args...]
# Runs a PySpark job in local mode inside the pod (one pod = one Spark application).
# See docs/architecture.md for the path to Spark-on-Kubernetes executors / Spark Operator.
set -euo pipefail

JOB="${1:?usage: run-job.sh <job.py> [args]}"
shift

CONF=(
  --conf "spark.hadoop.fs.s3a.access.key=${LAKEFS_ACCESS_KEY_ID:-}"
  --conf "spark.hadoop.fs.s3a.secret.key=${LAKEFS_SECRET_ACCESS_KEY:-}"
)
if [[ "${OPENLINEAGE_DISABLED:-false}" != "true" ]]; then
  CONF+=(--conf "spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener")
  CONF+=(--conf "spark.openlineage.transport.url=${OPENLINEAGE_URL:-http://marquez:5000}")
fi

exec /opt/spark/bin/spark-submit \
  --master "${SPARK_MASTER:-local[2]}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
  "${CONF[@]}" \
  "/opt/lakehouse/jobs/${JOB}" "$@"
