"""Rebuild hourly gold aggregates for the last N days.

Whole days are recomputed and written with dynamic partition overwrite. This keeps
the job idempotent (re-running gives the same result) and picks up late-arriving
events that silver accepted within its dedup window.
"""

from __future__ import annotations

import argparse
import math

from common import config
from common.tables import ensure_tables
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=math.ceil(config.DEDUP_WINDOW_HOURS / 24),
        help="Number of past days (plus today) to recompute.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("sensor-build-gold").getOrCreate()
    ensure_tables(spark)

    since = F.date_trunc("day", F.current_timestamp() - F.expr(f"INTERVAL {args.lookback_days} DAYS"))
    silver = spark.table(config.SILVER_TABLE).filter(F.col("event_ts") >= since)

    gold = (
        silver.groupBy(
            F.date_trunc("hour", "event_ts").alias("window_start"),
            "vehicle_id",
            F.substring("geohash6", 1, 5).alias("geohash5"),
        )
        .agg(
            F.count(F.lit(1)).alias("readings"),
            F.avg("speed_mps").alias("avg_speed_mps"),
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.max("vibration_rms").alias("max_vibration_rms"),
            F.min("battery_pct").alias("min_battery_pct"),
            F.sum(F.when(F.col("vibration_rms") > config.VIBRATION_ANOMALY_THRESHOLD, 1).otherwise(0))
            .cast("bigint")
            .alias("anomaly_readings"),
        )
        .withColumn("updated_at", F.current_timestamp())
        .select(
            "window_start", "vehicle_id", "geohash5", "readings", "avg_speed_mps",
            "avg_temperature_c", "max_vibration_rms", "min_battery_pct", "anomaly_readings", "updated_at",
        )
    )

    if gold.isEmpty():
        print("[gold] no silver data in lookback window, nothing to do")
        return

    gold.writeTo(config.GOLD_TABLE).overwritePartitions()
    print(f"[gold] rebuilt {gold.count()} rows for the last {args.lookback_days} day(s) + today")


if __name__ == "__main__":
    main()
