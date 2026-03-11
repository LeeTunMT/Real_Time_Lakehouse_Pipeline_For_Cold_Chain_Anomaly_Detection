
# =========== Job1 CONFIGURATIONS ===========
# DDL Definitions
# KAFKA SOURCE (Khớp với OGC SensorThings JSON từ Simulator)
"""
JSON mẫu: {"Datastream": {"@iot.id": 1001}, "result": 25.5, "phenomenonTime": "2024-..."}
{
 "phenomenonTime": "2025-10-26T01:05:12.250+07:00",
 "resultTime": "2025-10-26T01:05:12.350+07:00",
 "result": 4.3,
 "Datastream": { "@iot.id": 5001 }
}
 
"""
KAFKA_SOURCE_SENSOR = """
CREATE TABLE sensor_raw (
    Datastream ROW<`@iot.id` INT>, -- Map object JSON: "Datastream": { "@iot.id": 5001 }
    `result` DOUBLE,
    phenomenonTime STRING,
    resultTime STRING,
    -- Flink SQL tự động parse định dạng ISO 8601 '2025-10-26T01:05:12.250+07:00'
   `event_time` AS TO_TIMESTAMP(REPLACE(SUBSTRING(phenomenonTime, 1, 23), 'T', ' ')),

    -- Watermark trễ 10s để xử lý độ trễ mạng
    WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'sensor_raw',
    'properties.bootstrap.servers' = 'broker-1:9092,broker-2:9092,broker-3:9092',
    'properties.group.id' = 'flink_ingest_bronze_group_extended',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true',
    'scan.watermark.idle-timeout' = '15s'
);
"""

# --- ICEBERG CATALOG ---
ICEBERG_CATALOG = """
CREATE CATALOG lakehouse WITH (
    'type' = 'iceberg',
    'catalog-type' = 'hive',
    'uri' = 'thrift://hive-metastore:9083',
    'warehouse' = 's3a://my-bucket/warehouse/',
    'io-impl' = 'org.apache.iceberg.hadoop.HadoopFileIO',
    'fs.s3a.endpoint' = 'http://minio:9000',
    'fs.s3a.access.key' = 'admin',
    'fs.s3a.secret.key' = 'admin123',
    'fs.s3a.path.style.access' = 'true',
    'fs.s3a.connection.ssl.enabled' = 'false',
    'fs.s3a.impl' = 'org.apache.hadoop.fs.s3a.S3AFileSystem'
);
"""

# --- ICEBERG SINK (Bronze Table) ---
ICEBERG_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS bronze.sensor_raw_iceberg (
    datastream_id STRING,       -- Lấy từ Datastream.@iot.id
    sensor_value DOUBLE,    -- Lấy từ result
    original_ts STRING,     -- Lưu chuỗi gốc phenomenonTime (để debug nếu cần)
    result_time STRING,
    `event_time` TIMESTAMP(3),-- Dùng để partition/sort
    dt STRING               -- Partition Column (YYYY-MM-DD)
) PARTITIONED BY (dt) WITH (
    'format-version' = '2',
    'write.upsert.enabled' = 'false',
    'write.distribution-mode' = 'hash'
    -- 'write.target-file-size-bytes' = '134217728'  -- 128 MB -- high throughput with S3
);
"""



# =========== Job2 CONFIGURATIONS =========== 
class Config:
    # Kafka
    KAFKA_BOOTSTRAP_SERVERS = 'broker-1:9092,broker-2:9092,broker-3:9092'
    TOPIC_SENSOR_RAW = 'sensor_raw'
    TOPIC_SENSOR_ENRICHED = 'sensor_enriched'
    TOPIC_SENSOR_ALERTS = 'sensor_alerts'
    CONSUMER_GROUP = 'coldchain_detector_group'

    # Redis
    REDIS_HOST = 'redis'           # container
    REDIS_HOST_local = 'localhost' # local script
    REDIS_PORT = 6379
    REDIS_DB = 0
    REDIS_POOL_SIZE = 16
    REDIS_SOCKET_TIMEOUT = 2
    REDIS_CONNECT_TIMEOUT = 2
    REDIS_LOOKUP_TIMEOUT = 2

    # Postgres context DB
    PG_HOST = 'localhost'
    PG_PORT = 5434
    PG_DB = 'iot_context_db'
    PG_USER = 'iotuser'
    PG_PASS = 'iotpass'

    # Flink
    CHECKPOINT_INTERVAL = 5000 # 10000
    PARALLELISM = 3

    # Watermark
    WATERMARK_MAX_DELAY_S = 5




# =========== Job 3 CONFIGURATIONS===========


KAFKA_SOURCE_ALERTS = """
CREATE TABLE IF NOT EXISTS sensor_alerts_src (
    sensor_id STRING,
    datastream_id STRING,
    status STRING,
    anomalies STRING,
    sensor_name STRING,
    thing_name STRING,
    location STRING,
    `timestamp` STRING,
    result_time STRING,
    ingest_at STRING,
    trigger_ts_ms BIGINT,
    `event_time` AS TO_TIMESTAMP(REPLACE(SUBSTRING(`timestamp`, 1, 23), 'T', ' ')),
    WATERMARK FOR `event_time` AS `event_time` - INTERVAL '10' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'sensor_alerts',
    'properties.bootstrap.servers' = '{kafka}',
    'properties.group.id' = 'flink_alerts_bronze_group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors' = 'true'
)
""".format(kafka=Config.KAFKA_BOOTSTRAP_SERVERS)


# Iceberg Bronze table for alerts
ICEBERG_ALERTS_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS bronze.sensor_alerts_bronze (
    sensor_id STRING,
    datastream_id STRING,
    status STRING,
    anomalies STRING,
    sensor_name STRING,
    thing_name STRING,
    location STRING,
    `timestamp` STRING,
    result_time STRING,
    ingest_at STRING,
    trigger_ts_ms BIGINT,
    event_time TIMESTAMP(3),
    dt STRING
) PARTITIONED BY (dt) WITH (
    'format-version' = '2',
    'write.upsert.enabled' = 'false',
    'write.distribution-mode' = 'hash'
)
"""
