"""Publish a reproducible, versioned ML training dataset.

Reproducibility is anchored twice:
1. Iceberg: the exact silver snapshot is pinned with a tag (protected from expiry),
   so the source data can always be re-read with `VERSION AS OF '<tag>'`.
2. lakeFS: the materialised train/validation files plus a manifest are committed
   on a dedicated branch; the commit metadata records snapshot id, tag, row
   counts, split rule and code version.

The train/validation split is a deterministic hash of event_id, so re-running the
export on the same snapshot produces identical splits.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime, timezone

from common import config
from common.lakefs_client import LakeFSClient
from common.tables import ensure_tables
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SPLIT_RULE = "pmod(xxhash64(event_id), 10) < 8 -> train, else validation"
FEATURES = [
    "event_id", "vehicle_id", "event_ts", "lat", "lon", "geohash6", "alt_m", "speed_mps",
    "heading_deg", "temperature_c", "battery_pct", "vibration_rms", "frame_uri",
]


def safe_name(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]", "-", value).strip("-").lower()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-name", default="vibration-anomaly")
    parser.add_argument("--version", default="v1")
    parser.add_argument("--snapshot-id", type=int, default=None,
                        help="Re-export from a specific silver snapshot (default: current).")
    parser.add_argument("--merge-to-main", action="store_true")
    args = parser.parse_args()

    name, version = safe_name(args.dataset_name), safe_name(args.version)
    branch = f"ds-{name}-{version}"
    tag = f"ds_{name}_{version}".replace("-", "_")

    spark = SparkSession.builder.appName(f"export-dataset-{name}-{version}").getOrCreate()
    ensure_tables(spark)

    # 1) pin the source snapshot
    snapshot_id = args.snapshot_id
    if snapshot_id is None:
        rows = spark.sql(
            f"SELECT snapshot_id FROM {config.SILVER_TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()
        if not rows:
            raise SystemExit("silver table has no snapshots yet - let the streaming job run first")
        snapshot_id = rows[0]["snapshot_id"]
    spark.sql(
        f"ALTER TABLE {config.SILVER_TABLE} CREATE OR REPLACE TAG `{tag}` "
        f"AS OF VERSION {snapshot_id} RETAIN 365 DAYS"
    )
    print(f"[export] silver snapshot {snapshot_id} tagged as {tag}")

    # 2) build features + label + deterministic split
    source = spark.read.option("snapshot-id", snapshot_id).format("iceberg").load(config.SILVER_TABLE)
    dataset = (
        source.select(*FEATURES)
        .withColumn("hour_of_day", F.hour("event_ts"))
        .withColumn("label_vibration_anomaly",
                    (F.col("vibration_rms") > config.VIBRATION_ANOMALY_THRESHOLD).cast("int"))
        .withColumn("split", F.when(F.expr("pmod(xxhash64(event_id), 10) < 8"), "train")
                    .otherwise("validation"))
    )

    # 3) write files to a lakeFS branch through its S3 gateway
    lakefs = LakeFSClient(
        config.LAKEFS_ENDPOINT, config.LAKEFS_ACCESS_KEY_ID, config.LAKEFS_SECRET_ACCESS_KEY
    )
    lakefs.ensure_repository(config.LAKEFS_REPO, config.LAKEFS_STORAGE_NAMESPACE)
    lakefs.ensure_branch(config.LAKEFS_REPO, branch, source="main")

    rel_path = f"datasets/{name}/{version}"
    target = f"s3a://{config.LAKEFS_REPO}/{branch}/{rel_path}"
    dataset.write.mode("overwrite").partitionBy("split").parquet(target)

    counts = {r["split"]: r["count"] for r in dataset.groupBy("split").count().collect()}
    positives = dataset.filter("label_vibration_anomaly = 1").count()

    # 4) manifest + commit
    manifest = {
        "dataset": name,
        "version": version,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_table": config.SILVER_TABLE,
        "source_snapshot_id": snapshot_id,
        "source_iceberg_tag": tag,
        "label": f"vibration_rms > {config.VIBRATION_ANOMALY_THRESHOLD}",
        "split_rule": SPLIT_RULE,
        "row_counts": counts,
        "positive_labels": positives,
        "schema": json.loads(dataset.schema.json()),
        "code_version": config.GIT_SHA,
        "spark_version": spark.version,
    }
    lakefs.upload_object(
        config.LAKEFS_REPO, branch, f"{rel_path}/manifest.json",
        json.dumps(manifest, indent=2).encode(), "application/json",
    )
    commit_id = lakefs.commit(
        config.LAKEFS_REPO,
        branch,
        message=f"dataset {name} {version} from {config.SILVER_TABLE}@{snapshot_id}",
        metadata={
            "source_table": config.SILVER_TABLE,
            "source_snapshot_id": snapshot_id,
            "source_iceberg_tag": tag,
            "rows_train": counts.get("train", 0),
            "rows_validation": counts.get("validation", 0),
            "code_version": config.GIT_SHA,
        },
    )
    print(f"[export] committed lakeFS {config.LAKEFS_REPO}@{branch} commit={commit_id}")
    print(f"[export] rows: {counts}, positives: {positives}")

    if args.merge_to_main:
        ref = lakefs.merge(config.LAKEFS_REPO, branch, "main", f"publish dataset {name} {version}")
        print(f"[export] merged into main: {ref}")


if __name__ == "__main__":
    main()
