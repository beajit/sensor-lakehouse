"""Kafka -> Iceberg streaming ingestion (bronze, silver, quarantine).

Delivery semantics
------------------
* bronze is append-only and at-least-once (a retried micro-batch may append twice).
  It is a raw audit log, so this is acceptable and documented.
* silver is effectively exactly-once: rows are written with MERGE ... WHEN NOT MATCHED
  keyed on event_id, so retried batches and producer duplicates are absorbed.
  The MERGE is bounded to a time window on the target so Iceberg can prune files.
"""

from __future__ import annotations

from common import config, geo
from common.quality_rules import with_dq_reasons
from common.schemas import TELEMETRY_SCHEMA_V1
from common.tables import SILVER_COLUMNS, ensure_tables
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

QUARANTINE_COLUMNS = [
    "event_id", "vehicle_id", "payload", "dq_reasons",
    "kafka_partition", "kafka_offset", "kafka_ts", "ingested_at",
]


def build_spark() -> SparkSession:
    return SparkSession.builder.appName("sensor-streaming-ingest").getOrCreate()


def read_kafka(spark: SparkSession):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", config.MAX_OFFSETS_PER_TRIGGER)
        .load()
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("payload"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
    )


def make_batch_processor():
    geohash6 = F.udf(lambda lat, lon: geo.geohash_encode(lat, lon, 6), T.StringType())
    first_by_offset = Window.partitionBy("event_id").orderBy("kafka_partition", "kafka_offset")

    def process(batch_df, batch_id: int) -> None:
        session = batch_df.sparkSession
        batch = batch_df.withColumn("ingested_at", F.current_timestamp()).persist()
        try:
            if batch.isEmpty():
                return

            # 1) bronze: raw payloads, untouched
            (
                batch.withColumn("batch_id", F.lit(batch_id).cast("bigint"))
                .select("kafka_key", "payload", "kafka_topic", "kafka_partition",
                        "kafka_offset", "kafka_ts", "ingested_at", "batch_id")
                .writeTo(config.BRONZE_TABLE)
                .append()
            )

            # 2) parse + validate
            parsed = (
                batch.withColumn("r", F.from_json("payload", TELEMETRY_SCHEMA_V1))
                .select("payload", "kafka_partition", "kafka_offset", "kafka_ts", "ingested_at", "r.*")
            )
            checked = with_dq_reasons(parsed).persist()
            try:
                valid = (
                    checked.filter(F.size("dq_reasons") == 0)
                    .withColumn("_rn", F.row_number().over(first_by_offset))
                    .filter("_rn = 1")
                    .withColumn("geohash6", geohash6("lat", "lon"))
                    .select(*SILVER_COLUMNS)
                )
                rejected = checked.filter(F.size("dq_reasons") > 0).select(*QUARANTINE_COLUMNS)

                # 3) silver: idempotent upsert-by-insert (dedupe on event_id)
                valid.createOrReplaceTempView("silver_updates")
                session.sql(
                    f"""
                    MERGE INTO {config.SILVER_TABLE} t
                    USING silver_updates s
                    ON t.event_id = s.event_id
                       AND t.event_ts >= current_timestamp() - INTERVAL {config.DEDUP_WINDOW_HOURS} HOURS
                    WHEN NOT MATCHED THEN INSERT *
                    """
                )

                # 4) quarantine: keep every violated rule for root-cause analysis
                rejected.writeTo(config.QUARANTINE_TABLE).append()

                n_total = batch.count()
                n_rejected = rejected.count()
                print(f"[batch {batch_id}] received={n_total} rejected={n_rejected} "
                      f"valid_candidates={n_total - n_rejected}", flush=True)
            finally:
                checked.unpersist()
        finally:
            batch.unpersist()

    return process


def main() -> None:
    spark = build_spark()
    ensure_tables(spark)
    query = (
        read_kafka(spark)
        .writeStream.queryName("sensor_ingest")
        .foreachBatch(make_batch_processor())
        .option("checkpointLocation", config.CHECKPOINT_DIR)
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
