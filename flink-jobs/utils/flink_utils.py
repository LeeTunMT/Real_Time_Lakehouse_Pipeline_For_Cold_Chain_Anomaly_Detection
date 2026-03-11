# flink_utils.py

import json
import logging
from datetime import datetime, timezone
from dateutil import parser as dtparser
import redis
from pyflink.common import Row, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment, ProcessFunction, RuntimeContext
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema
)
from config.pipeline_config import Config

# Kafka Source 
def get_kafka_source(topic):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(Config.KAFKA_BOOTSTRAP_SERVERS)
        .set_topics(topic)
        .set_group_id(Config.CONSUMER_GROUP)
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

# Kafka Sink
def get_kafka_sink(topic_name):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(Config.KAFKA_BOOTSTRAP_SERVERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic_name)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build()
    )

# ProcessFunction for Parsing and Enriching
class ParseAndEnrichProcess(ProcessFunction):
    
    def open(self, ctx: RuntimeContext):
        self.redis = redis.Redis(
            host=Config.REDIS_HOST,
            port=Config.REDIS_PORT,
            db=Config.REDIS_DB,
            decode_responses=True,
            socket_timeout=Config.REDIS_SOCKET_TIMEOUT,
            socket_connect_timeout=Config.REDIS_CONNECT_TIMEOUT,
        )

    def process_element(self, value_str, ctx):
        try:
            if not value_str: return
            try:
                data = json.loads(value_str)
            except:
                return

            if "Datastream" not in data or "result" not in data:
                return

            ds_id = int(data["Datastream"]["@iot.id"])
            result_val = float(data["result"])
            pheno_time = dtparser.parse(data["phenomenonTime"]).astimezone(timezone.utc)
            result_time = dtparser.parse(data["resultTime"]).astimezone(timezone.utc)
            ingest_time = datetime.now(timezone.utc)

            try:
                delay_ms = (result_time - pheno_time).total_seconds() * 1000
            except:
                delay_ms = 0.0

            # Redis Enrichment
            redis_key = f"context:{ds_id}"
            try:
                context_str = self.redis.get(redis_key)
                context = json.loads(context_str) if context_str else {}
            except Exception:
                context = {}
            
            sensor_id = context.get("sensor_id", f"unknown_{ds_id}")
            
            profile = {}
            if context.get("sensor_metadata"):
                try:
                    meta = context["sensor_metadata"]
                    if isinstance(meta, str):
                        meta = json.loads(meta)
                    profile = meta.get("profile", {})
                except:
                    pass

            pro_name = context.get("property_name", "unknown")
            pro_symbol = context.get("unit", "unklnown")
            enriched_record = {
                "datastream_id": ds_id,
                "sensor_id": str(sensor_id),
                "sensor_name": context.get("sensor_name", "Unknown"),
                "thing_name": context.get("thing_name", "Unknown"),
                "timestamp": pheno_time.isoformat(),
                "result_time": result_time.isoformat(),
                "ingest_at": ingest_time.isoformat(),
                "readings": {
                    pro_name: result_val
                    # ,"unit": pro_symbol
                },
                
                "location": {
                    "id": context.get("location_id"),
                    "name": context.get("location_name")
                }
            }

            yield enriched_record

        except Exception as e:
            print(e)

    def close(self):
        if hasattr(self, 'redis'):
            self.redis.close()
