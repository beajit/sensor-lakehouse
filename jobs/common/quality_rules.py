"""Declarative data-quality rules.

Each rule is a Spark SQL predicate that is TRUE when a record VIOLATES the rule.
Rules are evaluated together; a record can fail several at once and all reasons
are kept in the quarantine table, which makes root-cause analysis much easier
than a single boolean flag.
"""

from __future__ import annotations

from . import config


def build_rules(
    geofence: tuple[float, float, float, float] = config.GEOFENCE,
    late_window_hours: int = config.DEDUP_WINDOW_HOURS,
    supported_versions: tuple[int, ...] = config.SUPPORTED_SCHEMA_VERSIONS,
) -> dict[str, str]:
    lat_min, lat_max, lon_min, lon_max = geofence
    versions = ", ".join(str(v) for v in supported_versions)
    return {
        "missing_event_id": "event_id IS NULL OR length(trim(event_id)) = 0",
        "missing_vehicle_id": "vehicle_id IS NULL OR length(trim(vehicle_id)) = 0",
        "missing_event_ts": "event_ts IS NULL",
        "unsupported_schema_version": f"schema_version IS NULL OR schema_version NOT IN ({versions})",
        "invalid_coordinates": (
            "lat IS NULL OR lon IS NULL OR lat NOT BETWEEN -90 AND 90 OR lon NOT BETWEEN -180 AND 180"
        ),
        "outside_geofence": (
            "lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180 AND "
            f"(lat NOT BETWEEN {lat_min} AND {lat_max} OR lon NOT BETWEEN {lon_min} AND {lon_max})"
        ),
        "battery_out_of_range": "battery_pct IS NOT NULL AND (battery_pct < 0 OR battery_pct > 100)",
        "speed_out_of_range": "speed_mps IS NOT NULL AND (speed_mps < 0 OR speed_mps > 70)",
        "future_event_ts": "event_ts > current_timestamp() + INTERVAL 5 MINUTES",
        "event_too_late": f"event_ts < current_timestamp() - INTERVAL {int(late_window_hours)} HOURS",
    }


def with_dq_reasons(df, rules: dict[str, str] | None = None):
    """Add an array<string> column `dq_reasons` listing every violated rule."""
    from pyspark.sql import functions as F

    rules = rules or build_rules()
    checks = [F.when(F.expr(predicate), F.lit(name)) for name, predicate in rules.items()]
    return df.withColumn("dq_reasons", F.array_compact(F.array(*checks)))
