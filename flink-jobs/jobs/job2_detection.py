import json
import logging
from datetime import datetime, timezone
from dateutil import parser as dtparser

from pyflink.common import WatermarkStrategy, Duration, Types
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer

from config.pipeline_config import Config
from logic.detection_algorithm import DetectionProcess
from utils.flink_utils import get_kafka_source, get_kafka_sink, ParseAndEnrichProcess

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
LOG = logging.getLogger("Job2_ColdChain")

def ensure_json_str(obj):
    if isinstance(obj, str):
        return obj
    return json.dumps(obj, default=str)

# CUSTOM TIMESTAMP ASSIGNER (Explicit Class)
class CustomTimestampAssigner(TimestampAssigner):
    """
    class extract timestamp from the 'timestamp' field in the record when assigning watermarks.
    """
    def extract_timestamp(self, value, record_timestamp):
        # value là dict (đã được parse ở bước trước)
        try:
            ts_str = value["timestamp"]
            dt = dtparser.parse(ts_str)
            return int(dt.timestamp() * 1000) # milliseconds
        except Exception as e:
            return int(datetime.now().timestamp() * 1000)

def run_job2():
    LOG.info(">>> Starting Job 2: Cold Chain Detection")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(Config.PARALLELISM)
    env.enable_checkpointing(Config.CHECKPOINT_INTERVAL)

    # Source
    raw_stream = env.from_source(
        get_kafka_source(Config.TOPIC_SENSOR_RAW),
        WatermarkStrategy.no_watermarks(),
        "Kafka Raw Source"
    )

    # Enrich (Parse -> Dict)
    enriched_stream = raw_stream.process(
        ParseAndEnrichProcess(),
        output_type=Types.PICKLED_BYTE_ARRAY() 
    )

    # Watermark Strategy
    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(Config.WATERMARK_MAX_DELAY_S)
    ).with_timestamp_assigner(
        CustomTimestampAssigner() # transmit the class explicitly
    )

    stream_with_wm = enriched_stream.assign_timestamps_and_watermarks(watermark_strategy)

    # Sink Enriched
    stream_with_wm \
        .map(ensure_json_str, output_type=Types.STRING()) \
        .sink_to(get_kafka_sink(Config.TOPIC_SENSOR_ENRICHED)) \
        .name("Sink Enriched")

    # apply detection al
    keyed_stream = stream_with_wm.key_by(lambda x: x["sensor_id"])

    alerts_stream = keyed_stream \
        .process(DetectionProcess(), output_type=Types.PICKLED_BYTE_ARRAY()) \
        .name("Anomaly Detection")

    # Sink Alerts
    alerts_stream \
        .map(ensure_json_str, output_type=Types.STRING()) \
        .sink_to(get_kafka_sink(Config.TOPIC_SENSOR_ALERTS)) \
        .name("Sink Alerts")

    env.execute("Job2_ColdChain_Detection")

if __name__ == "__main__":
    run_job2()