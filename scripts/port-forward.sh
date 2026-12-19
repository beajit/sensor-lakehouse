#!/usr/bin/env bash
# Forward all web UIs / APIs to localhost. Ctrl+C stops everything.
set -euo pipefail
NS="${NS:-lakehouse}"

forward() { kubectl -n "$NS" port-forward "svc/$1" "$2" >/dev/null 2>&1 & }

forward minio 9001:9001
forward minio 9000:9000
forward trino 8080:8080
forward lakefs 8000:8000
forward marquez 5000:5000
forward marquez-web 3000:3000
forward spark-streaming-ui 4040:4040

cat <<INFO
  MinIO console    http://localhost:9001   (lakehouse-admin / lakehouse-admin-secret)
  Trino UI         http://localhost:8080   (any user name)
  lakeFS           http://localhost:8000   (AKIAIOSFOLQUICKSTART / wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY)
  Marquez lineage  http://localhost:3000
  Spark UI         http://localhost:4040   (streaming job)
Press Ctrl+C to stop.
INFO
trap 'kill $(jobs -p) 2>/dev/null' EXIT
wait
