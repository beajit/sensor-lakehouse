#!/usr/bin/env bash
# End-to-end smoke test against a running cluster.
set -euo pipefail
NS="${NS:-lakehouse}"
fail=0

trino() { kubectl -n "$NS" exec deploy/trino -- trino --catalog iceberg --output-format TSV --execute "$1" 2>/dev/null; }
check() {  # name, sql, min_value
  local v; v="$(trino "$2" | tail -1 || echo 0)"
  if [[ "${v:-0}" =~ ^[0-9]+$ ]] && (( v >= $3 )); then echo "  OK   $1 = $v"; else echo "  FAIL $1 = ${v:-n/a} (expected >= $3)"; fail=1; fi
}

echo "Iceberg tables (via Trino):"
check "bronze rows"             "SELECT count(*) FROM bronze.telemetry_raw" 1
check "silver rows"             "SELECT count(*) FROM silver.telemetry" 1
check "quarantined rows"        "SELECT count(*) FROM quality.telemetry_rejected" 1
dups="$(trino "SELECT count(*) - count(DISTINCT event_id) FROM silver.telemetry" | tail -1 || echo 1)"
[[ "$dups" == "0" ]] && echo "  OK   silver is duplicate-free" || { echo "  FAIL silver has $dups duplicate event_ids"; fail=1; }

echo "Lineage (Marquez):"
if kubectl -n "$NS" run "smoke-curl-$RANDOM" --rm -i --quiet --restart=Never --image=curlimages/curl:8.10.1 -- \
     curl -sf http://marquez:5000/api/v1/namespaces/sensor-lakehouse/jobs | grep -q '"name"'; then
  echo "  OK   jobs registered in namespace sensor-lakehouse"
else
  echo "  WARN no lineage jobs yet (run 'make gold' and check OpenLineage listener logs)"
fi

exit $fail
