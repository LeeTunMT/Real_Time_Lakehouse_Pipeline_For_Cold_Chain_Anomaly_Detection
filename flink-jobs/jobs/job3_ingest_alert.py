# job3_alerts_to_iceberg.py
import os
from pyflink.table import EnvironmentSettings, TableEnvironment
from config.pipeline_config import (
    ICEBERG_CATALOG,
    KAFKA_SOURCE_ALERTS,
    ICEBERG_ALERTS_TABLE_DDL,
)

PARALLELISM = 2 # set default parallelism for the job

def run_job3():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)
    config = t_env.get_config().get_configuration()

    # parallelism & checkpoint (similar to job1; tune as needed)
    config.set_string("parallelism.default", str( max(1, PARALLELISM) ))
    config.set_string("execution.checkpointing.interval", "5s")
    config.set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
    config.set_string("execution.checkpointing.timeout", "1min")
    config.set_string("execution.checkpointing.max-concurrent-checkpoints", "1")
    
    # Create catalog / DB
    print(">>> [1/4] Initializing Catalogs for Job3...")
    t_env.execute_sql(ICEBERG_CATALOG)
    t_env.use_catalog("lakehouse")
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS bronze")

    # Create Kafka source table for alerts (in default_catalog)
    t_env.use_catalog("default_catalog")
    t_env.execute_sql(KAFKA_SOURCE_ALERTS)

    # Create Iceberg target table
    t_env.use_catalog("lakehouse")
    t_env.execute_sql(ICEBERG_ALERTS_TABLE_DDL)

    # ETL: insert from kafka source into iceberg bronze table
    print(">>> [3/4] Submitting Insert Job for Alerts -> Iceberg...")
    stmt = """
        INSERT INTO lakehouse.bronze.sensor_alerts_bronze
        SELECT
            sensor_id,
            datastream_id,
            sensor_name,
            thing_name,
            location,
            status,
            CAST(anomalies AS STRING) AS anomalies,
            `timestamp`,
            ingest_at,
            result_time,
            trigger_ts_ms,
            event_time,
            DATE_FORMAT(event_time, 'yyyy-MM-dd') AS dt
        FROM default_catalog.default_database.sensor_alerts_src
        WHERE sensor_id IS NOT NULL
    """

    job_result = t_env.execute_sql(stmt)
    # job_client might be None in some envs; guard access
    try:
        job_id = job_result.get_job_client().get_job_id()
    except Exception:
        job_id = "<submitted>"

    print(f">>> [4/4] Job Submitted! Job ID: {job_id}")


if __name__ == "__main__":
    run_job3()