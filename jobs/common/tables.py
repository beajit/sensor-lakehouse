"""Iceberg table definitions (idempotent bootstrap).

Design notes
------------
* bronze  - raw Kafka payloads, append-only, partitioned by ingestion day. Lets us
            replay/re-parse history after a bug fix without going back to Kafka.
* silver  - validated, de-duplicated events. Partitioned by event day plus a hash
            bucket on vehicle_id: coarse enough to avoid the small-files problem,
            fine enough for pruning. Rows are sorted by geohash6 + event_ts inside
            files so min/max column statistics allow spatial data skipping
            without exploding the partition count.
* quality - rejected records with *all* violated rule names.
* gold    - hourly per-vehicle, per-geohash5 aggregates for analytics.
"""

from __future__ import annotations

from pyspark.sql.utils import AnalysisException

from . import config

COMMON_PROPS = (
    "'format-version'='2', "
    "'write.parquet.compression-codec'='zstd', "
    "'write.metadata.delete-after-commit.enabled'='true', "
    "'write.metadata.previous-versions-max'='50'"
)

SILVER_COLUMNS = [
    "event_id", "vehicle_id", "sensor_id", "event_ts", "lat", "lon", "alt_m", "speed_mps",
    "heading_deg", "temperature_c", "vibration_rms", "battery_pct", "frame_uri", "schema_version",
    "geohash6", "kafka_partition", "kafka_offset", "ingested_at",
]

DDL = {
    config.BRONZE_TABLE: f"""
        CREATE TABLE {config.BRONZE_TABLE} (
            kafka_key        STRING,
            payload          STRING,
            kafka_topic      STRING,
            kafka_partition  INT,
            kafka_offset     BIGINT,
            kafka_ts         TIMESTAMP,
            ingested_at      TIMESTAMP,
            batch_id         BIGINT
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    config.SILVER_TABLE: f"""
        CREATE TABLE {config.SILVER_TABLE} (
            event_id         STRING NOT NULL,
            vehicle_id       STRING,
            sensor_id        STRING,
            event_ts         TIMESTAMP,
            lat              DOUBLE,
            lon              DOUBLE,
            alt_m            DOUBLE,
            speed_mps        DOUBLE,
            heading_deg      DOUBLE,
            temperature_c    DOUBLE,
            vibration_rms    DOUBLE,
            battery_pct      DOUBLE,
            frame_uri        STRING COMMENT 'URI of the camera frame in object storage',
            schema_version   INT,
            geohash6         STRING,
            kafka_partition  INT,
            kafka_offset     BIGINT,
            ingested_at      TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(event_ts), bucket(8, vehicle_id))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    config.QUARANTINE_TABLE: f"""
        CREATE TABLE {config.QUARANTINE_TABLE} (
            event_id         STRING,
            vehicle_id       STRING,
            payload          STRING,
            dq_reasons       ARRAY<STRING>,
            kafka_partition  INT,
            kafka_offset     BIGINT,
            kafka_ts         TIMESTAMP,
            ingested_at      TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
    config.GOLD_TABLE: f"""
        CREATE TABLE {config.GOLD_TABLE} (
            window_start       TIMESTAMP,
            vehicle_id         STRING,
            geohash5           STRING,
            readings           BIGINT,
            avg_speed_mps      DOUBLE,
            avg_temperature_c  DOUBLE,
            max_vibration_rms  DOUBLE,
            min_battery_pct    DOUBLE,
            anomaly_readings   BIGINT,
            updated_at         TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(window_start))
        TBLPROPERTIES ({COMMON_PROPS})
    """,
}

# Statements applied only right after a table is first created.
POST_CREATE = {
    config.SILVER_TABLE: [f"ALTER TABLE {config.SILVER_TABLE} WRITE ORDERED BY geohash6, event_ts"],
}


def table_exists(spark, name: str) -> bool:
    try:
        spark.table(name).schema  # noqa: B018 - forces resolution
        return True
    except AnalysisException:
        return False


def ensure_tables(spark) -> None:
    for ns in config.NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{ns}")
    for name, ddl in DDL.items():
        if table_exists(spark, name):
            continue
        try:
            spark.sql(ddl)
        except AnalysisException as exc:  # another job created it concurrently
            if "already exists" not in str(exc).lower():
                raise
            continue
        for stmt in POST_CREATE.get(name, []):
            spark.sql(stmt)
        print(f"[bootstrap] created {name}")
