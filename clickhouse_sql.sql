
-- create table and materialized view for sensor enriched data pipeline

CREATE TABLE IF NOT EXISTS sensor_enriched (
    sensor_id String,
    sensor_name String,
    timestamp DateTime64(3),
    ingest_at DateTime64(3),
    delay_ms Float32,
    metric_type String,
    value Float32,
    location_name String
) ENGINE = MergeTree()
ORDER BY (sensor_id, timestamp);

CREATE TABLE IF NOT EXISTS queue_sensor_enriched (
    sensor_id String,
    sensor_name String,
    timestamp String, 
    ingest_at String,
    delay_ms Float32,
    readings Map(String, Float32), 
    location Tuple(id Int32, name String)
) ENGINE = Kafka('broker-1:9092,broker-2:9092,broker-3:9092', 'sensor_enriched', 'clickhouse_group', 'JSONEachRow');


CREATE MATERIALIZED VIEW mv_sensor_enriched TO sensor_enriched AS
SELECT
    sensor_id,
    sensor_name,
    parseDateTimeBestEffortOrNull(timestamp) AS timestamp,
    parseDateTimeBestEffortOrNull(ingest_at) AS ingest_at,
    delay_ms,
    arrayElement(mapKeys(readings), 1) as metric_type,
    arrayElement(mapValues(readings), 1) as value,
    tupleElement(location, 'name') as location_name
FROM queue_sensor_enriched;

CREATE TABLE IF NOT EXISTS sensor_alerts (
    sensor_id String,
    timestamp DateTime64(3),
    status String,
    alert_type String,
    alert_metric String,
    alert_value Float32,
    alert_detail String,
    location_name String
) ENGINE = MergeTree()
ORDER BY (timestamp, sensor_id);

CREATE TABLE IF NOT EXISTS queue_sensor_alerts (
    sensor_id String,
    timestamp String,
    status String,
    anomalies Array(Tuple(type String, metric String, value Float32, detail String)),
    location Tuple(id Int32, name String)
) ENGINE = Kafka('broker-1:9092,broker-2:9092,broker-3:9092', 'sensor_alerts', 'clickhouse_alert_group', 'JSONEachRow');

CREATE MATERIALIZED VIEW mv_sensor_alerts TO sensor_alerts AS
SELECT
    sensor_id,
    parseDateTimeBestEffortOrNull(timestamp) AS timestamp,
    status,
    tupleElement(anomalies_flat, 'type') AS alert_type,
    tupleElement(anomalies_flat, 'metric') AS alert_metric,
    tupleElement(anomalies_flat, 'value') AS alert_value,
    tupleElement(anomalies_flat, 'detail') AS alert_detail,
    tupleElement(location, 'name') as location_name
FROM queue_sensor_alerts
ARRAY JOIN anomalies AS anomalies_flat;