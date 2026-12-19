"""Iceberg table maintenance: compaction, manifest rewrite, snapshot expiry, orphan cleanup.

Streaming writes create many small files. Without regular maintenance, query
planning and object-storage costs grow continuously. Snapshots referenced by a
tag (see export_training_dataset.py) are protected from expiry, so published
training datasets remain reproducible.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from common import config
from common.tables import ensure_tables
from pyspark.sql import SparkSession

TABLES = [config.BRONZE_TABLE, config.SILVER_TABLE, config.QUARANTINE_TABLE, config.GOLD_TABLE]


def short_name(table: str) -> str:
    return table.split(".", 1)[1]  # strip catalog: 'silver.telemetry'


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-retention-hours", type=int, default=24)
    parser.add_argument("--retain-last", type=int, default=20)
    parser.add_argument("--orphan-retention-days", type=int, default=3)
    parser.add_argument("--target-file-mb", type=int, default=128)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("sensor-table-maintenance").getOrCreate()
    ensure_tables(spark)

    now = datetime.now(timezone.utc)
    expire_before = (now - timedelta(hours=args.snapshot_retention_hours)).strftime("%Y-%m-%d %H:%M:%S")
    orphan_before = (now - timedelta(days=args.orphan_retention_days)).strftime("%Y-%m-%d %H:%M:%S")
    target_bytes = args.target_file_mb * 1024 * 1024
    cat = config.CATALOG

    def run(label: str, sql: str) -> None:
        # One failing step (e.g. a commit conflict with the running stream) must not
        # block maintenance of the other tables; Iceberg retries on the next run.
        try:
            spark.sql(sql).show(truncate=False)
        except Exception as exc:  # noqa: BLE001
            print(f"[maintenance]   {label} failed: {exc}")

    for table in TABLES:
        t = short_name(table)
        print(f"[maintenance] {table}")
        run("rewrite_data_files",
            f"""CALL {cat}.system.rewrite_data_files(
                    table => '{t}',
                    options => map(
                        'target-file-size-bytes', '{target_bytes}',
                        'min-input-files', '5',
                        'partial-progress.enabled', 'true'))"""
        )
        run("rewrite_manifests", f"CALL {cat}.system.rewrite_manifests(table => '{t}')")
        run("expire_snapshots",
            f"""CALL {cat}.system.expire_snapshots(
                    table => '{t}',
                    older_than => TIMESTAMP '{expire_before}',
                    retain_last => {args.retain_last})"""
        )
        run("remove_orphan_files",
            f"""CALL {cat}.system.remove_orphan_files(
                    table => '{t}',
                    older_than => TIMESTAMP '{orphan_before}')"""
        )


if __name__ == "__main__":
    main()
