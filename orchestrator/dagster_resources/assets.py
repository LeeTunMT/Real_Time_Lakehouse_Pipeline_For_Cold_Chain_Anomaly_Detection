import subprocess
import re
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

SPARK_MASTER_JOB_PATH_1 = "/opt/spark/jobs/job1.py"
SPARK_MASTER_JOB_PATH_2 = "/opt/spark/jobs/job2.py"

def run_spark_submit(script_path, task_name, context):
    """
    Wrapper chạy Spark Submit, bắt log để lấy record_count.
    Returns:
        int: Số lượng record xử lý (nếu bắt được), mặc định là 0.
    """
    cmd = [
        "docker", "exec", "-i", "spark-master",
        "spark-submit",
        "--master", "spark://spark-master:7077",
        "--deploy-mode", "client",
        "--name", f"Dagster_{task_name}",
        # Configs S3/Hive
        "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
        "--conf", "spark.hadoop.fs.s3a.access.key=admin",
        "--conf", "spark.hadoop.fs.s3a.secret.key=admin123",
        "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
        "--conf", "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem",
        "--conf", "spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083",
        script_path,
        "--task", task_name
    ]
    
    context.log.info(f"Submitting Spark Task [{task_name}]: {' '.join(cmd)}")
    
    process = subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    
    # Đọc log realtime và bắt metric
    captured_count = 0
    full_stdout = []
    
    # Loop qua từng dòng log để tìm metric
    while True:
        line = process.stdout.readline()
        if not line and process.poll() is not None:
            break
        if line:
            full_stdout.append(line)
            # context.log.info(line.strip()) # Uncomment if want to see all logs in Dagster UI
            
            # Regex find pattern: DAGSTER_METRIC_RECORD_COUNT=1234
            match = re.search(r"DAGSTER_METRIC_RECORD_COUNT=(\d+)", line)
            if match:
                captured_count = int(match.group(1))
                context.log.info(f"Found metric record_count: {captured_count}")

    stdout_str = "".join(full_stdout)
    stderr_str = process.stderr.read()

    if stderr_str: 
        context.log.warning(f"Spark Stderr:\n{stderr_str}")
        
    if process.returncode != 0:
        context.log.error(f"Spark Job Failed. Stdout:\n{stdout_str}")
        raise Exception(f"Spark Job Failed. Exit Code: {process.returncode}")
    
    return captured_count

# --- SILVER LAYER ASSETS ---

@asset(group_name="lakehouse_silver", compute_kind="spark")
def telemetry_enriched(context: AssetExecutionContext):
    """Table: lakehouse.silver.telemetry_enriched"""
    count = run_spark_submit(SPARK_MASTER_JOB_PATH_1, "telemetry", context)
    return MaterializeResult(
        metadata={
            "table": "telemetry_enriched",
            "record_count": MetadataValue.int(count), # Hiển thị số đẹp trên UI
            "pipeline_layer": "Silver"
        }
    )

@asset(group_name="lakehouse_silver", compute_kind="spark")
def alerts_enriched(context: AssetExecutionContext):
    """Table: lakehouse.silver.alerts_enriched"""
    count = run_spark_submit(SPARK_MASTER_JOB_PATH_1, "alerts", context)
    return MaterializeResult(
        metadata={
            "table": "alerts_enriched",
            "record_count": MetadataValue.int(count)
        }
    )

@asset(
    group_name="lakehouse_silver", 
    compute_kind="spark",
    deps=[telemetry_enriched, alerts_enriched]
)
def telemetry_with_alerts(context: AssetExecutionContext):
    """Table: lakehouse.silver.telemetry_with_alerts (Joined View)"""
    count = run_spark_submit(SPARK_MASTER_JOB_PATH_1, "enrich_join", context)
    return MaterializeResult(
        metadata={
            "table": "telemetry_with_alerts",
            "record_count": MetadataValue.int(count)
        }
    )

# --- GOLD LAYER ASSETS ---

@asset(
    group_name="lakehouse_gold", 
    compute_kind="spark",
    deps=[telemetry_enriched]
)
def sensor_hourly_metrics(context: AssetExecutionContext):
    """Table: lakehouse.gold.sensor_hourly_metrics"""
    count = run_spark_submit(SPARK_MASTER_JOB_PATH_2, "hourly_metrics", context)
    return MaterializeResult(
        metadata={
            "grain": "hourly",
            "record_count": MetadataValue.int(count)
        }
    )

@asset(
    group_name="lakehouse_gold", 
    compute_kind="spark",
    deps=[telemetry_enriched]
)
def location_daily_quality_score(context: AssetExecutionContext):
    """Table: lakehouse.gold.location_daily_quality_score"""
    count = run_spark_submit(SPARK_MASTER_JOB_PATH_2, "daily_quality", context)
    return MaterializeResult(
        metadata={
            "grain": "daily",
            "record_count": MetadataValue.int(count)
        }
    )

@asset(
    group_name="lakehouse_gold", 
    compute_kind="spark",
    deps=[alerts_enriched]
)
def alert_daily_summary(context: AssetExecutionContext):
    """Table: lakehouse.gold.alert_daily_summary"""
    count = run_spark_submit(SPARK_MASTER_JOB_PATH_2, "alert_summary", context)
    return MaterializeResult(
        metadata={
            "grain": "daily",
            "record_count": MetadataValue.int(count)
        }
    )