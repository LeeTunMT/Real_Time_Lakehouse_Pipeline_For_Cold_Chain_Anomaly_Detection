import time
import json
import math
import multiprocessing
from datetime import datetime, timezone
from scipy.io import loadmat
import pandas as pd
from confluent_kafka import Producer

# ================= CONFIG =================
BOOTSTRAP_SERVERS = "localhost:9094,localhost:9095,localhost:9096"
TOPIC_NAME = "sensor_raw"

FILES = {
    401: "/Users/letuanminhthanh/Desktop/project/data-generator/journal.pone.0315322.s001.mat",
    402: "/Users/letuanminhthanh/Desktop/project/data-generator/journal.pone.0315322.s002.mat",
    403: "/Users/letuanminhthanh/Desktop/project/data-generator/journal.pone.0315322.s003.mat",
}

START_DATALAKE_ID = 7201
ROW_INTERVAL = 60.0 

# Cột cơ sở cho: Temp, Hum, Pres, CO2, O2
PROPS_BASE_COL = [0, 30, 60, 90, 120]

# ================= KAFKA PRODUCER =================
producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": "sensor-replay-sequential",
    "linger.ms": 0,
    "acks": 1
})

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")

# ================= MAIN REPLAY LOGIC =================
def run_replay():
    datasets = {}
    for thing_id, path in FILES.items():
        print(f"[*] Loading {path}...")
        datasets[thing_id] = pd.DataFrame(loadmat(path)["data"])

    # Tìm số lượng row tối thiểu để đồng bộ giữa 3 file
    min_rows = min(len(df) for df in datasets.values())
    print(f"[*] Start replaying {min_rows} rows. Total datastreams: 450")

    for row_idx in range(min_rows):
        start_time = time.time()
        now_str = datetime.now(timezone.utc).isoformat()
        
        # Gửi dữ liệu cho từng Thing (401, 402, 403)
        for thing_id, df in datasets.items():
            thing_offset = (thing_id - 401) * 150

            # Duyệt qua 30 sensor nodes
            for node_idx in range(30):
                node_id_offset = node_idx * 5

                # Duyệt qua 5 thuộc tính của mỗi node
                for p_idx, col_base in enumerate(PROPS_BASE_COL):
                   
                    datastream_id = START_DATALAKE_ID + thing_offset + node_id_offset + p_idx
                    
                    # LẤY GIÁ TRỊ: Từ cột tương ứng trong file .mat
                    val_col = col_base + node_idx
                    sensor_value = float(df.iloc[row_idx, val_col])

                    # TẠO PAYLOAD: Khớp với schema của Job 1 (job1_ingest_raw.py)
                    payload = {
                        "phenomenonTime": now_str,
                        "resultTime": now_str,
                        "result": sensor_value,
                        "Datastream": { "@iot.id": datastream_id },
                        "event_time": now_str
                    }

                    # Produce tới Kafka
                    producer.produce(
                        TOPIC_NAME,
                        key=str(datastream_id),
                        value=json.dumps(payload),
                        callback=delivery_report
                    )

        # Flush để đảm bảo toàn bộ 450 messages đã lên Kafka
        producer.flush()
        
        elapsed = time.time() - start_time
        wait_time = max(0, ROW_INTERVAL - elapsed)
        
        print(f"[{now_str}] Row {row_idx} sent. Waiting {wait_time:.2f}s for next sample...")
        time.sleep(wait_time)

if __name__ == "__main__":
    run_replay()