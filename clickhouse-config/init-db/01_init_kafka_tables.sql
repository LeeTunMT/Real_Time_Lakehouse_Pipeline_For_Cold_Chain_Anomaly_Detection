-- clickhouse-config/init-db/01_init_kafka_tables.sql

-- Bảng đích (Storage)
CREATE TABLE IF NOT EXISTS default.sensor_enriched (
    sensor_id String,
    sensor_name String,
    timestamp DateTime64(3),
    result_time DateTime64(3),
    ingest_at DateTime64(3),
    metric_type String,
    value Float32,
    thing_name String,
    location_name String
) ENGINE = MergeTree()
ORDER BY (sensor_id, timestamp);

-- Bảng Queue (Kafka Consumer)
CREATE TABLE IF NOT EXISTS default.queue_sensor_enriched (
    sensor_id String,
    sensor_name String,
    timestamp String,
    result_time String,
    ingest_at String,
    readings Map(String, Float32),
    thing_name String,
    location Tuple(id Int32, name String)
) ENGINE = Kafka('broker-1:9092,broker-2:9092,broker-3:9092', 'sensor_enriched', 'clickhouse_group', 'JSONEachRow');

-- Materialized View (ETL: Flatten Data -> Storage)
CREATE MATERIALIZED VIEW IF NOT EXISTS default.mv_sensor_enriched TO default.sensor_enriched AS
SELECT
    sensor_id,
    sensor_name,
    parseDateTimeBestEffortOrNull(timestamp) AS timestamp,
    parseDateTimeBestEffortOrNull(result_time) AS result_time,
    parseDateTimeBestEffortOrNull(ingest_at) AS ingest_at,
    -- Lấy key đầu tiên trong map readings làm metric type
    arrayElement(mapKeys(readings), 1) as metric_type,
    -- Lấy value tương ứng
    arrayElement(mapValues(readings), 1) as value,
    thing_name,
    tupleElement(location, 'name') as location_name
FROM default.queue_sensor_enriched;


-- 2. SENSOR ALERTS PIPELINE
-- =========================================================

-- Bảng đích (Storage)
CREATE TABLE IF NOT EXISTS default.sensor_alerts (
    sensor_id String,
    sensor_name String,
    thing_name String,
    timestamp DateTime64(3),
    result_time DateTime64(3),
    ingest_at DateTime64(3),
    trigger_ts_ms Int64,
    status String,
    alert_type String,
    alert_metric String,
    alert_value Float32,
    alert_detail String,
    location_name String
) ENGINE = MergeTree()
ORDER BY (timestamp, sensor_id);

-- Bảng Queue (Kafka Consumer)
CREATE TABLE default.queue_sensor_alerts (
    sensor_id String,
    sensor_name String,
    thing_name String,
    timestamp String,
    result_time String,
    ingest_at String,
    trigger_ts_ms Int64,
    status String,
    anomalies Array(Tuple(
        type String,
        metric String,
        value Float32,
        detail String
    )),
    location Tuple(id Int32, name String)
) ENGINE = Kafka('broker-1:9092,broker-2:9092,broker-3:9092', 'sensor_alerts', 'clickhouse_alert_group', 'JSONEachRow');

-- Materialized View (ETL: Unnest Array -> Storage)
CREATE MATERIALIZED VIEW default.mv_sensor_alerts
TO default.sensor_alerts AS
SELECT
    sensor_id,
    sensor_name,
    thing_name,
    parseDateTimeBestEffortOrNull(timestamp)     AS timestamp,
    parseDateTimeBestEffortOrNull(result_time)   AS result_time,
    parseDateTimeBestEffortOrNull(ingest_at)     AS ingest_at,
    trigger_ts_ms,
    status,
    tupleElement(anomalies_flat, 'type')   AS alert_type,
    tupleElement(anomalies_flat, 'metric') AS alert_metric,
    tupleElement(anomalies_flat, 'value')  AS alert_value,
    tupleElement(anomalies_flat, 'detail') AS alert_detail,
    tupleElement(location, 'name') AS location_name
FROM default.queue_sensor_alerts
ARRAY JOIN anomalies AS anomalies_flat;