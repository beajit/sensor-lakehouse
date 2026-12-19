"""Central, environment-driven configuration for all jobs.

Everything that differs between environments (endpoints, credentials, thresholds)
comes from environment variables so the same container image runs unchanged
in kind, a test cluster or production.
"""

from __future__ import annotations

import os


def _floats(raw: str) -> tuple[float, ...]:
    return tuple(float(x) for x in raw.split(","))


# --- Iceberg -----------------------------------------------------------------
CATALOG = os.getenv("ICEBERG_CATALOG", "lake")
NAMESPACES = ("bronze", "silver", "quality", "gold")

BRONZE_TABLE = f"{CATALOG}.bronze.telemetry_raw"
SILVER_TABLE = f"{CATALOG}.silver.telemetry"
QUARANTINE_TABLE = f"{CATALOG}.quality.telemetry_rejected"
GOLD_TABLE = f"{CATALOG}.gold.vehicle_hourly"

# --- Kafka / streaming ---------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor.telemetry")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/checkpoints/streaming_ingest")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "15 seconds")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))

# --- Data quality ----------------------------------------------------------------
# Events older than this are rejected as "too late". The same window bounds the
# MERGE-based de-duplication in silver, so both rules stay consistent.
DEDUP_WINDOW_HOURS = int(os.getenv("DEDUP_WINDOW_HOURS", "48"))
# Operating area (lat_min, lat_max, lon_min, lon_max). Default: greater Bremen.
GEOFENCE: tuple[float, float, float, float] = _floats(os.getenv("GEOFENCE", "52.95,53.25,8.45,9.05"))  # type: ignore[assignment]
VIBRATION_ANOMALY_THRESHOLD = float(os.getenv("VIBRATION_ANOMALY_THRESHOLD", "3.0"))
SUPPORTED_SCHEMA_VERSIONS = (1,)

# --- lakeFS (dataset versioning) ------------------------------------------------
LAKEFS_ENDPOINT = os.getenv("LAKEFS_ENDPOINT", "http://lakefs:8000")
LAKEFS_REPO = os.getenv("LAKEFS_REPO", "sensor-datasets")
LAKEFS_STORAGE_NAMESPACE = os.getenv("LAKEFS_STORAGE_NAMESPACE", "s3://lakefs-data/sensor-datasets")
LAKEFS_ACCESS_KEY_ID = os.getenv("LAKEFS_ACCESS_KEY_ID", "")
LAKEFS_SECRET_ACCESS_KEY = os.getenv("LAKEFS_SECRET_ACCESS_KEY", "")

# --- Build metadata (recorded in dataset manifests) -----------------------------
GIT_SHA = os.getenv("GIT_SHA", "unknown")
