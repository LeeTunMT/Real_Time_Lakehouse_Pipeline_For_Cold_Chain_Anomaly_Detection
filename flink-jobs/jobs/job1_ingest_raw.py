import os
from pyflink.table import EnvironmentSettings, TableEnvironment
from config.pipeline_config import (
    KAFKA_SOURCE_SENSOR, 
    ICEBERG_CATALOG, 
    ICEBERG_TABLE_DDL
)

def run_job1():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)
    config = t_env.get_config().get_configuration()

    config.set_string("parallelism.default", "3")
    
    # Tăng lên 300s. 30s là quá nhanh với MinIO/S3, dễ gây failure.
    config.set_string("execution.checkpointing.interval", "30s") 
    config.set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
    config.set_string("execution.checkpointing.timeout", "3min")
    # Cho phép checkpoint kế tiếp xảy ra dù cái trước chưa xong hẳn (tăng throughput)
    config.set_string("execution.checkpointing.max-concurrent-checkpoints", "1") # maybe fix operator 1 stuck
    
    config.set_string("classloader.check-leaked-classloader", "false")
    config.set_string("classloader.resolve-order", "child-first")

    config.set_string("table.exec.mini-batch.enabled", "true") # Enable Mini-Batch, if not, use global config: 'write.target-file-size-bytes'
    config.set_string("table.exec.mini-batch.allow-latency", "5s")
    config.set_string("table.exec.mini-batch.size", "2000") # max 2k rows per mini-batch
    
    print(">>> [1/4] Initializing Catalogs...")

    # Tạo Catalog & DB
    t_env.execute_sql(ICEBERG_CATALOG)
    t_env.use_catalog("lakehouse")
    t_env.execute_sql("CREATE DATABASE IF NOT EXISTS bronze")
    
    # Tạo Source & Sink
    t_env.use_catalog("default_catalog")
    t_env.execute_sql(KAFKA_SOURCE_SENSOR)
    
    t_env.use_catalog("lakehouse")
    t_env.execute_sql(ICEBERG_TABLE_DDL)

    print(">>> [3/4] Submitting Insert Job...")
    
    # 3. Flatten JSON -> Iceberg
    stmt = """
            INSERT INTO lakehouse.bronze.sensor_raw_iceberg
            SELECT 
                CAST(Datastream.`@iot.id` AS STRING) as datastream_id,
                `result` as sensor_value,
                phenomenonTime as original_ts,
                resultTime as result_time,
                `event_time`, 
                DATE_FORMAT(`event_time`, 'yyyy-MM-dd') as dt
            FROM default_catalog.default_database.sensor_raw
            WHERE Datastream.`@iot.id` IS NOT NULL 
        """
    
    job_result = t_env.execute_sql(stmt)
    print(f">>> [4/4] Job Submitted! Job ID: {job_result.get_job_client().get_job_id()}")
if __name__ == '__main__':
    run_job1()