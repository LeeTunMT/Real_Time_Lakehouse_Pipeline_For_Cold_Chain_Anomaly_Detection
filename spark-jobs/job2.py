import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    col, window, date_trunc, current_timestamp, 
    avg, min, max, count, sum, when, lit, coalesce
)
from pyspark.sql.types import TimestampType
from datetime import datetime
import argparse

def calculate_hourly_metrics(spark):
    """
    Gold Table 1: sensor_hourly_metrics
    Mục đích: Vẽ biểu đồ đường (Line Chart) theo dõi biến động nhiệt độ/độ ẩm theo giờ.
    Grain: 1 dòng = 1 Cảm biến / 1 Giờ.
    """
    print("\n>>> [Gold] Calculating Hourly Metrics...")

    # 1. read Silver Telemetry
    today = datetime.now().strftime("%Y-%m-%d") 
    
    # [Check] Đảm bảo namespace tồn tại
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    try:
        df_silver = spark.read.format("iceberg").load("lakehouse.silver.telemetry_enriched") \
            .filter(col("ingest_dt") == today)
        
        if df_silver.isEmpty():
            print(">>> No data in Silver to process.")
            return

    except Exception as e:
        print(f">>> Error reading Silver table: {e}")
        return

    # 2. Aggregation Logic
    df_agg = df_silver.filter(col("dq_status") == "VALID") \
        .groupBy(
            window(col("event_time"), "1 hour"), 
            col("datastream_id"),
            col("thing_name"),
            col("location_name"),
            col("property_name"),
            col("uom_json")
        ).agg(
            avg("value").alias("avg_val"),
            max("value").alias("max_val"),
            min("value").alias("min_val"),
            count("value").alias("reading_count")
        )

    # 3. Làm đẹp kết quả
    df_final = df_agg.select(
        col("window.start").alias("hour_start"),
        col("datastream_id"),
        col("thing_name"),
        col("location_name"),
        col("property_name"),
        col("uom_json"),
        F.round(col("avg_val"), 2).alias("avg_val"),
        col("max_val"),
        col("min_val"),
        col("reading_count"),
        F.date_format(col("window.start"), "yyyy-MM-dd").alias("report_date"),
        current_timestamp().alias("processed_at")
    )

    df_final.cache()
    record_count = df_final.count()

    # 4. Write to Gold (Upsert/Merge)
    print(">>> [Gold] Merging into sensor_hourly_metrics...")
    
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.gold.sensor_hourly_metrics (
            hour_start TIMESTAMP,
            datastream_id INT,
            thing_name STRING,
            location_name STRING,
            property_name STRING,
            uom_json STRING,
            avg_val DOUBLE,
            max_val DOUBLE,
            min_val DOUBLE,
            reading_count LONG,
            report_date STRING,
            processed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (report_date)
        TBLPROPERTIES (
            'format-version'='2',
            'write.upsert.enabled'='true',
            'write.metadata.compression-codec'='gzip'
        )
    """)

    df_final.createOrReplaceTempView("source_hourly")
    
    # Merge
    spark.sql("""
        MERGE INTO lakehouse.gold.sensor_hourly_metrics t
        USING source_hourly s
        ON t.datastream_id = s.datastream_id AND t.hour_start = s.hour_start
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    print(f"DAGSTER_METRIC_RECORD_COUNT={record_count}")
    print(">>> [Gold] Hourly Metrics Merge completed.")
    df_final.unpersist()

def calculate_daily_quality(spark):
    """
    Gold Table 2: location_daily_quality_score
    Mục đích: Dashboard quản lý chất lượng. Kho nào thiết bị chập chờn?
    """
    print("\n>>> [Gold] Calculating Daily Data Quality Scores...")

    # [FIX] Tạo namespace trước khi thao tác
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    df_silver = spark.read.format("iceberg").load("lakehouse.silver.telemetry_enriched")

    # Group by Ngày + Location
    df_agg = df_silver.groupBy(
        F.date_format(col("event_time"), "yyyy-MM-dd").alias("report_date"),
        col("location_name")
    ).agg(
        count("*").alias("total_readings"),
        sum(when(col("dq_status") == "VALID", 1).otherwise(0)).alias("valid_count"),
        sum(when(col("dq_status") == "MISSING_VAL", 1).otherwise(0)).alias("missing_count"),
        sum(when(col("dq_status") == "ORPHAN_CONTEXT", 1).otherwise(0)).alias("orphan_count")
    )

    # Tính Availability Score (%)
    df_final = df_agg.withColumn(
        "availability_score", 
        F.round((col("valid_count") / col("total_readings")) * 100, 2)
    ).withColumn("processed_at", current_timestamp())

    df_final.cache()
    record_count = df_final.count()

    print(">>> [Gold] Merging location_daily_quality_score...")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.gold.location_daily_quality_score (
            report_date STRING,
            location_name STRING,
            total_readings LONG,
            valid_count LONG,
            missing_count LONG,
            orphan_count LONG,
            availability_score DOUBLE,
            processed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (report_date)
        TBLPROPERTIES (
            'format-version'='2',
            'write.metadata.compression-codec'='gzip'
        )
    """)

    df_final.createOrReplaceTempView("source_dq")
    
    # [FIX] Kiểm tra kỹ Logic Merge
    spark.sql("""
        MERGE INTO lakehouse.gold.location_daily_quality_score t
        USING source_dq s
        ON t.report_date = s.report_date AND t.location_name = s.location_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    print(f"DAGSTER_METRIC_RECORD_COUNT={record_count}")
    print(">>> [Gold] Daily Quality Merge completed.")

    df_final.unpersist()

def calculate_alert_summary(spark):
    """
    Gold Table 3: alert_daily_summary
    """
    print("\n>>> [Gold] Calculating Alert Summaries...")

    # [FIX] Tạo namespace
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.gold")

    df_alerts = spark.read.format("iceberg").load("lakehouse.silver.alerts_enriched")

    df_agg = df_alerts.groupBy(
        col("dt").alias("report_date"),
        col("location").alias("location_name"),
        col("status").alias("alert_severity"), # CRITICAL, WARNING...
        col("thing_name")
    ).agg(
        count("*").alias("total_alerts"),
        max("trigger_ts_utc").alias("last_alert_ts")
    )

    df_final = df_agg.withColumn("processed_at", current_timestamp())

    df_final.cache()
    record_count = df_final.count()

    print(">>> [Gold] Merging alert_daily_summary...")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS lakehouse.gold.alert_daily_summary (
            report_date STRING,
            location_name STRING,
            alert_severity STRING,
            thing_name STRING,
            total_alerts LONG,
            last_alert_ts TIMESTAMP,
            processed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (report_date)
        TBLPROPERTIES ('write.metadata.compression-codec'='gzip')
    """)

    df_final.createOrReplaceTempView("source_alert_sum")
    
    spark.sql("""
        MERGE INTO lakehouse.gold.alert_daily_summary t
        USING source_alert_sum s
        ON t.report_date = s.report_date 
           AND t.location_name = s.location_name 
           AND t.thing_name = s.thing_name
           AND t.alert_severity = s.alert_severity
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    
    print(f"DAGSTER_METRIC_RECORD_COUNT={record_count}")
    print(">>> [Gold] Alert Summary Merge completed.")
    df_final.unpersist()

def run_compaction(spark):
    print("\n>>> [Maintenance] Running Compaction for Gold...")
    tables = [
        "lakehouse.gold.sensor_hourly_metrics", 
        "lakehouse.gold.location_daily_quality_score",
        "lakehouse.gold.alert_daily_summary"
    ]
    for tbl in tables:
        try:
            spark.sql(f"CALL lakehouse.system.rewrite_data_files(table => '{tbl}')")
            print(f"Compaction done for {tbl}")
        except Exception as e:
            print(f"Compaction skipped/failed for {tbl}: {e}")

def main():
    parser = argparse.ArgumentParser(description="Gold Layer Analytics")
    parser.add_argument("--task", type=str, required=True, 
                        choices=["hourly_metrics", "daily_quality", "alert_summary", "compaction"],
                        help="Specific task to run")
    args = parser.parse_args()

    spark = SparkSession.builder \
        .appName(f"Gold_Analytics_{args.task.upper()}") \
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    
    try:
        # Switch case
        if args.task == "hourly_metrics":
            calculate_hourly_metrics(spark)
        elif args.task == "daily_quality":
            calculate_daily_quality(spark)
        elif args.task == "alert_summary":
            calculate_alert_summary(spark)
        elif args.task == "compaction":
            run_compaction(spark)
            
        print(f"\n>>> GOLD TASK {args.task} COMPLETED SUCCESSFULLY")
    except Exception as e:
        # In lỗi ra Stderr để Dagster có thể bắt được thông báo cụ thể
        print(f"\n>>> TASK {args.task} FAILED: {e}", file=sys.stderr)
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()