"""Spark schema for the telemetry event contract (schema_version = 1)."""

from __future__ import annotations

from pyspark.sql import types as T

TELEMETRY_SCHEMA_V1 = T.StructType(
    [
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("event_id", T.StringType()),
        T.StructField("vehicle_id", T.StringType()),
        T.StructField("sensor_id", T.StringType()),
        T.StructField("event_ts", T.TimestampType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("alt_m", T.DoubleType()),
        T.StructField("speed_mps", T.DoubleType()),
        T.StructField("heading_deg", T.DoubleType()),
        T.StructField("temperature_c", T.DoubleType()),
        T.StructField("vibration_rms", T.DoubleType()),
        T.StructField("battery_pct", T.DoubleType()),
        T.StructField("frame_uri", T.StringType()),
    ]
)
