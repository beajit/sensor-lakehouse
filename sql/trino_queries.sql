-- Example queries. Run with:  make trino   (catalog = iceberg)

-- 1. Volume and freshness per layer
SELECT 'bronze' AS layer, count(*) AS n, max(ingested_at) AS latest FROM bronze.telemetry_raw
UNION ALL SELECT 'silver', count(*), max(ingested_at) FROM silver.telemetry
UNION ALL SELECT 'quarantine', count(*), max(ingested_at) FROM quality.telemetry_rejected;

-- 2. Data quality: why were records rejected?
SELECT reason, count(*) AS n
FROM quality.telemetry_rejected
CROSS JOIN UNNEST(dq_reasons) AS t(reason)
GROUP BY reason
ORDER BY n DESC;

-- 3. Geospatial: readings within 1.5 km of Bremen Hauptbahnhof in the last hour
SELECT vehicle_id, count(*) AS readings,
       round(min(ST_Distance(to_spherical_geography(ST_Point(lon, lat)),
                             to_spherical_geography(ST_Point(8.8133, 53.0831)))), 1) AS closest_m
FROM silver.telemetry
WHERE event_ts > current_timestamp - INTERVAL '1' HOUR
  AND ST_Distance(to_spherical_geography(ST_Point(lon, lat)),
                  to_spherical_geography(ST_Point(8.8133, 53.0831))) < 1500
GROUP BY vehicle_id
ORDER BY closest_m;

-- 4. Spatial heat map from gold (geohash5 cells, ~5 km)
SELECT geohash5, sum(readings) AS readings, sum(anomaly_readings) AS anomalies
FROM gold.vehicle_hourly
GROUP BY geohash5
ORDER BY anomalies DESC
LIMIT 20;

-- 5. Iceberg metadata: snapshots, files and partitions (storage layout analysis)
SELECT committed_at, snapshot_id, operation, summary['added-data-files'] AS added_files
FROM silver."telemetry$snapshots" ORDER BY committed_at DESC LIMIT 10;

SELECT partition, record_count, file_count, total_size
FROM silver."telemetry$partitions" ORDER BY total_size DESC LIMIT 10;

SELECT count(*) AS files, round(avg(file_size_in_bytes) / 1024.0, 1) AS avg_kb
FROM silver."telemetry$files";   -- many tiny files => run `make maintenance`

-- 6. Time travel: the exact data behind a published training dataset
--    (tag created by the export job, e.g. ds_vibration_anomaly_v1)
SELECT count(*) FROM silver.telemetry FOR VERSION AS OF 'ds_vibration_anomaly_v1';

SELECT name, type, snapshot_id FROM silver."telemetry$refs";
