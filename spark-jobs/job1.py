import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    col, to_utc_timestamp, current_timestamp, coalesce, lit, when,
    broadcast, to_timestamp, from_unixtime
)
from pyspark.sql.types import DoubleType, StringType, IntegerType
from pyspark.storagelevel import StorageLevel
from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime
import argparse

# Cấu hình kết nối Postgres (Context Data)
PG_URL = "jdbc:postgresql://iot-context:5432/iot_context_db"
PG_PROPERTIES = {
    "user": "iotuser",
    "password": "iotpass",
    "driver": "org.postgresql.Driver"
}

def load_full_context(spark):
    """
    Load 5 bảng Postgres và Join thành một Master Context DataFrame.
    Datastreams -> (Sensors, ObservedProperties, Things -> Locations)
    """
    print(">>> [Context] Loading Tables from Postgres...")

    # Load raw tables
    df_loc = spark.read.jdbc(PG_URL, "locations", properties=PG_PROPERTIES) \
        .withColumnRenamed("name", "loc_name") \
        .withColumnRenamed("description", "loc_desc")

    df_things = spark.read.jdbc(PG_URL, "things", properties=PG_PROPERTIES) \
        .withColumnRenamed("name", "thing_name") \
        .withColumnRenamed("description", "thing_desc")

    df_sensors = spark.read.jdbc(PG_URL, "sensors", properties=PG_PROPERTIES) \
        .withColumnRenamed("name", "sensor_name") \
        .withColumnRenamed("metadata_json", "sensor_metadata")

    df_props = spark.read.jdbc(PG_URL, "observed_properties", properties=PG_PROPERTIES) \
        .withColumnRenamed("name", "property_name") \
        .withColumnRenamed("definition_uri", "property_uri")

    df_ds = spark.read.jdbc(PG_URL, "datastreams", properties=PG_PROPERTIES) \
        .withColumnRenamed("name", "datastream_name") \
        .withColumnRenamed("unit_of_measurement", "uom_json")

    # Cast JSON/complex columns to STRING to avoid schema issues when merging into Iceberg
    df_ds = df_ds.withColumn("uom_json", col("uom_json").cast(StringType()))
    df_sensors = df_sensors.withColumn("sensor_metadata", col("sensor_metadata").cast(StringType()))
    df_loc = df_loc.withColumn("location_geojson", col("location_geojson").cast(StringType()))

    # Construct Master Context (Denormalized)
    print(">>> [Context] Building Context Master View...")

    df_context = df_ds.join(df_things, df_ds.fk_thing_id == df_things.thing_id, "left") \
        .join(df_loc, df_things.fk_location_id == df_loc.location_id, "left") \
        .join(df_sensors, df_ds.fk_sensor_id == df_sensors.sensor_id, "left") \
        .join(df_props, df_ds.fk_property_id == df_props.property_id, "left") \
        .select(
            df_ds.datastream_id,
            df_ds.datastream_name,
            df_ds.uom_json,
            df_things.thing_id,
            df_things.thing_name,
            df_loc.location_id,
            df_loc.loc_name.alias("location_name"),
            df_loc.location_geojson,
            df_sensors.sensor_id.alias("phys_sensor_id"),
            df_sensors.sensor_name,
            df_props.property_name,
            df_props.property_id
        ).dropDuplicates(["datastream_id"])

    # Persist because we'll broadcast and reuse it many times
    df_context = df_context.persist(StorageLevel.MEMORY_AND_DISK)
    df_context.count()  # materialize cache
    print(">>> [Context] Context master persisted and materialized.")

    return df_context

def process_telemetry(spark, df_context):
    """
    Xử lý bảng sensor_raw_iceberg
    Clean -> Validate -> Enrich -> Merge Silver
    """
    print("\n>>> [Telemetry] Processing Bronze Telemetry...")

    # 1. Read Bronze
    today_str = datetime.now().strftime("%Y-%m-%d")
    df_raw = spark.read.format("iceberg").load("lakehouse.bronze.sensor_raw_iceberg") \
            .filter(col("dt") == lit(today_str))
        
        # Nếu không có data thì skip
    if df_raw.rdd.isEmpty():
        print(">>> No telemetry data found for this date. Skipping.")
        return

    # 2. Standardize & Clean
    df_std = (
            df_raw
            # [FIX 1] Cast về IntegerType để khớp với bảng Silver (INT)
            .withColumn("datastream_id", col("datastream_id").cast(IntegerType())) 
            .withColumn("value", col("sensor_value").cast(DoubleType()))
            .withColumn("sensor_value_raw", col("sensor_value").cast(StringType()))
            # event_time đã là timestamp, giữ nguyên hoặc cast lại cho chắc
            .withColumn("event_time", col("event_time")) 
            .withColumn("event_time_utc", to_utc_timestamp(col("event_time"), "UTC"))
            .withColumn("ingest_dt", col("dt"))
            .withColumn("original_ts", col("original_ts").cast(StringType()))
        )
    
    # 3. Deduplication
    df_dedup = df_std.dropDuplicates(["datastream_id", "event_time_utc"])
    print(f"Telemetry after dedup count: {df_dedup.count()}")

    # 4. Enrichment
    df_joined = df_dedup.alias("d") \
        .join(
            broadcast(df_context).alias("c"),
            col("d.datastream_id") == col("c.datastream_id"),
            "left"
        ) \
        .select(
            "d.*",          
            "c.thing_name", 
            "c.thing_id",
            "c.location_name",
            "c.property_name",
            "c.sensor_name",
            "c.uom_json",
            "c.location_geojson"
        )

    # 5. Data Quality Tagging
    df_final = df_joined.withColumn("dq_status",
        when(col("value").isNull(), lit("MISSING_VAL"))
        .when(col("thing_id").isNull(), lit("ORPHAN_CONTEXT"))
        .otherwise(lit("VALID"))
    ).withColumn("processed_at", current_timestamp())

    # 6. Chọn cột clean cho Silver
    df_silver = df_final.select(
        col("datastream_id"),
        col("event_time_utc").alias("event_time"),
        col("value"),
        col("dq_status"),
        col("thing_name"),
        col("location_name"),
        col("sensor_name"),
        col("property_name"),
        col("uom_json"),
        col("location_geojson"),
        col("ingest_dt"),
        col("processed_at")
    )

    # print("Silver sample:")
    # df_silver.show(3, truncate=False)
    df_silver.cache()
    record_count = df_silver.count()
    print(f">>> Records to process: {record_count}")

    # 7. MERGE into Silver (Iceberg)
    print(">>> [Telemetry] Merging into lakehouse.silver.telemetry_enriched...")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    
    # [FIX 2] Thay đổi codec từ 'zstd' sang 'gzip' để fix lỗi IllegalArgumentException
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.silver.telemetry_enriched (
            datastream_id INT,
            event_time TIMESTAMP,
            value DOUBLE,
            dq_status STRING,
            thing_name STRING,
            location_name STRING,
            sensor_name STRING,
            property_name STRING,
            uom_json STRING,
            location_geojson STRING,
            ingest_dt STRING,
            processed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (ingest_dt)
        TBLPROPERTIES (
            'format-version'='2',
            'write.upsert.enabled'='true',
            'write.distribution-mode'='hash',
            'write.sort-order'='event_time',
            'write.metadata.compression-codec'='gzip' 
        )
    """)

    # Register temp view then MERGE
    df_silver.createOrReplaceTempView("source_telemetry")
    
    # Thực hiện MERGE
    spark.sql("""
        MERGE INTO lakehouse.silver.telemetry_enriched t
        USING source_telemetry s
        ON t.datastream_id = s.datastream_id AND t.event_time = s.event_time
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"DAGSTER_METRIC_RECORD_COUNT={record_count}")
    print(">>> [Telemetry] Merge completed.")
    df_silver.unpersist()

def process_alerts(spark, df_context):
    """
    Xử lý bảng sensor_alerts_bronze
    Clean -> Validate -> Enrich -> Merge Silver
    """
    print("\n>>> [Alerts] Processing Bronze Alerts...")

    # 1. Read Bronze Alerts
    today_str = datetime.now().strftime("%Y-%m-%d")
    df_raw = spark.read.format("iceberg").load("lakehouse.bronze.sensor_alerts_bronze") \
        .filter(col("dt") == lit(today_str))
    print("Read bronze.sensor_alerts_bronze:")
    df_raw.printSchema()

    # 2. Standardize
    df_std = (
        df_raw
        .withColumn("datastream_id", col("datastream_id").cast(IntegerType())) 
        .withColumn("status", col("status").cast(StringType()))
        .withColumn("anomalies", col("anomalies").cast(StringType()))
        .withColumn("thing_name", col("thing_name").cast(StringType()))
        .withColumn("location", col("location").cast(StringType()))
        .withColumn("timestamp", col("timestamp").cast(StringType())) # Giữ lại string gốc nếu cần
        
        # Xử lý thời gian sự kiện (Event Time)
        .withColumn(
            "event_time_local",
            to_timestamp(col("event_time"))
        )
        .withColumn(
            "event_time_utc",
            to_utc_timestamp(col("event_time_local"), "Asia/Ho_Chi_Minh")
        )
        
        # Xử lý thời gian trigger (Trigger Time from MS)
        # trigger_ts_ms (long) -> seconds (double) -> timestamp -> UTC
        .withColumn(
            "trigger_ts_local",
            to_timestamp((col("trigger_ts_ms") / 1000).cast("double"))
        )
        .withColumn(
            "trigger_ts_utc",
            to_utc_timestamp(col("trigger_ts_local"), "Asia/Ho_Chi_Minh")
        )
        
        # Tạo partition column
        .withColumn(
            "dt",
            date_format(col("event_time_local"), "yyyy-MM-dd")
        )
    )

    # 3. Deduplication
    df_dedup = df_std.dropDuplicates(["datastream_id", "trigger_ts_utc"])
    print(f"Alerts after dedup count: {df_dedup.count()}")

    # 4. Enrichment 
    # (Hiện tại giữ nguyên logic của bạn là không join thêm context phức tạp,
    # nhưng đã cast ID sang INT nên sau này muốn join cũng dễ dàng)

    # 5. DQ Tagging
    df_final = (
            df_dedup
            .withColumn(
                "dq_status",
                when(col("datastream_id").isNull(), lit("INVALID_ID"))
                .otherwise(lit("VALID"))
            )
            .withColumn("processed_at", current_timestamp())
        )
    
    # 6. Select Silver Schema
    df_silver = df_final.select(
        col("datastream_id"),
        col("event_time_utc").alias("event_time"),
        col("trigger_ts_utc"),
        col("status"),
        F.coalesce(col("anomalies"), lit("[]")).cast(StringType()).alias("anomalies"),
        col("dq_status"),
        col("thing_name"),
        col("location"),
        col("timestamp"),
        col("dt"),
        col("processed_at")
    )

    df_silver.cache()
    record_count = df_silver.count()

    print("Alerts Silver sample:")
    df_silver.show(3, truncate=False)

    print(">>> [Alerts] Merging into lakehouse.silver.alerts_enriched...")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.silver.alerts_enriched (
            datastream_id INT,
            event_time TIMESTAMP,
            trigger_ts_utc TIMESTAMP,
            status STRING,
            anomalies STRING,
            dq_status STRING,
            thing_name STRING,
            location STRING,
            timestamp STRING,
            dt STRING,
            processed_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (dt)
        TBLPROPERTIES (
            'format-version'='2',
            'write.upsert.enabled'='true',
            'write.distribution-mode'='hash',
            'write.sort-order'='trigger_ts_utc',
            'write.metadata.compression-codec'='gzip'
        )
    """)

    # 7. MERGE into Silver
    df_silver.createOrReplaceTempView("source_alerts")

    spark.sql("""
        MERGE INTO lakehouse.silver.alerts_enriched t
        USING source_alerts s
        ON t.datastream_id = s.datastream_id
           AND t.trigger_ts_utc = s.trigger_ts_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"DAGSTER_METRIC_RECORD_COUNT={record_count}")
    print(">>> [Alerts] Merge completed.")
    df_silver.unpersist()

def run_compaction(spark):
    """
    Chạy thủ tục gộp file nhỏ (Small file compaction)
    Rất quan trọng cho hiệu năng.
    """
    print("\n>>> [Maintenance] Running Compaction...")
    tables = ["lakehouse.silver.telemetry_enriched", "lakehouse.silver.alerts_enriched"]

    for tbl in tables:
        try:
            print(f"Compacting {tbl}...")
            spark.sql(f"CALL lakehouse.system.rewrite_data_files(table => '{tbl}')")
            print(f"Compaction called for {tbl}")
        except Exception as e:
            print(f"Skipping compaction for {tbl}: {e}")

def enrich_telemetry_with_alerts(spark):
    """
    Hàm nâng cao: Kết hợp bảng Silver Telemetry và Silver Alerts
    Mục đích: Tạo ra View phân tích 'Nguyên nhân - Kết quả'.
    Logic: Tìm xem bản ghi telemetry này có nằm trong vùng thời gian xảy ra Alert không.
    """
    print("\n>>> [Analysis] Enriching Telemetry with Alerts (Interval Join)...")

    # 1. Đọc 2 bảng Silver vừa tạo
    df_telemetry = spark.read.format("iceberg").load("lakehouse.silver.telemetry_enriched")
    df_alerts = spark.read.format("iceberg").load("lakehouse.silver.alerts_enriched")

    # 2. Thực hiện Interval Join
    # Logic: Telemetry được coi là "bị alert" nếu nó xảy ra trong khoảng 
    # [Thời gian Alert trigger - 60s] đến [Thời gian Alert trigger + 10s]
    # (Giả sử Flink mất 1 chút thời gian để tính toán alert)
    
    df_alerts_renamed = df_alerts.select(
        col("datastream_id").alias("a_id"),
        col("trigger_ts_utc"),
        col("status").alias("alert_status"),
        col("anomalies").alias("alert_details")
    )

    # Join Condition
    # t.id == a.id AND a.trigger_ts - 60s <= t.event_time <= a.trigger_ts + 10s
    cond = (
        (col("datastream_id") == col("a_id")) & 
        (col("event_time") >= col("trigger_ts_utc") - expr("INTERVAL 60 SECONDS")) &
        (col("event_time") <= col("trigger_ts_utc") + expr("INTERVAL 10 SECONDS"))
    )

    df_joined = df_telemetry.join(df_alerts_renamed, cond, "left")

    # 3. Làm sạch kết quả sau Join
    # Nếu không match được alert nào (NULL) -> Điền "NORMAL"
    df_result = df_joined.withColumn("final_status", 
        coalesce(col("alert_status"), lit("NORMAL"))
    ).select(
        col("datastream_id"),
        col("event_time"),
        col("value"),
        col("thing_name"),
        col("location_name"),
        col("final_status"),      # NORMAL, WARNING, CRITICAL
        col("alert_details"),
        col("trigger_ts_utc").alias("linked_alert_ts")
    )

    df_result.cache()
    record_count = df_result.count()

    # print("Sample Joined Data:")
    # df_result.filter(col("final_status") != "NORMAL").show(5)

    print(">>> [Analysis] Writing to lakehouse.silver.telemetry_with_alerts...")
    
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.silver.telemetry_with_alerts (
            datastream_id INT,
            event_time TIMESTAMP,
            value DOUBLE,
            thing_name STRING,
            location_name STRING,
            final_status STRING,
            alert_details STRING,
            linked_alert_ts TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (hours(event_time))
        TBLPROPERTIES ('write.metadata.compression-codec'='gzip')
    """)
    
    df_result.write \
        .format("iceberg") \
        .mode("overwrite") \
        .saveAsTable("lakehouse.silver.telemetry_with_alerts")
    
    print(f"DAGSTER_METRIC_RECORD_COUNT={record_count}")
    print(">>> [Analysis] Completed.")
    df_result.unpersist()

def main():
    parser = argparse.ArgumentParser(description="Silver Layer ETL")
    parser.add_argument("--task", type=str, required=True, 
                        choices=["telemetry", "alerts", "enrich_join", "compaction"],
                        help="Specific task to run")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName(f"Silver_ETL_{args.task.upper()}") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    try:

        if args.task in ["telemetry", "enrich_join"]:
            df_context_master = load_full_context(spark)
        else:
            df_context_master = None

        # SWITCH CASE LOGIC
        if args.task == "telemetry":
            process_telemetry(spark, df_context_master)
        
        elif args.task == "alerts":

            process_alerts(spark, df_context_master) 

        elif args.task == "enrich_join":
            enrich_telemetry_with_alerts(spark)

        elif args.task == "compaction":
            run_compaction(spark)

        print(f"\n>>> TASK {args.task} COMPLETED SUCCESSFULLY")

    except Exception as e:
        print(f"\n>>> TASK {args.task} FAILED: {e}", file=sys.stderr)
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()