import time
import json
import random
import re
import pandas as pd
import multiprocessing
import pytz
import itertools
import math
from datetime import datetime, timedelta
from confluent_kafka import Producer

# configurations
BOOTSTRAP_SERVERS = "localhost:9094,localhost:9095,localhost:9096"
TOPIC_NAME = "sensor_raw"
FILE_PATH = "./data-metadata/datastreams.csv"
TZ_VN = pytz.timezone('Asia/Ho_Chi_Minh')

SEND_INTERVAL = 60.0 # send data every 60 seconds for each datastream
NUM_PROCESSES = 4 # num of parallel worker processes

# Threshold of telemetry sensor with thing - can be call rules
THRESHOLDS = {
    "Temperature - Pharma_Warehouse": (2.0, 8.0),
    "Temperature - FreshFood_Container": (2.0, 4.0),
    "Temperature - Fruit_ColdStorage": (1.0, 4.0),
    "Temperature - ProcessedFood_Freezer": (-22.0, -18.0),
    "Temperature - Seed_MiniWarehouse": (2.0, 8.0),
    "Temperature - Cosmetic_ColdBox": (15.0, 25.0),
    "Humidity - Pharma_Warehouse": (40.0, 70.0),
    "Humidity - FreshFood_Container": (85.0, 95.0),
    "Humidity - Fruit_ColdStorage": (90.0, 95.0),
    "Humidity - ProcessedFood_Freezer": (90.0, 95.0),
    "Humidity - Seed_MiniWarehouse": (30.0, 45.0),
    "Humidity - Cosmetic_ColdBox": (50.0, 65.0),
    "CO2 - Fruit_ColdStorage": (5.0, 20.0),
    "O2 - Fruit_ColdStorage": (19.0, 22.0),
    "Ethylene - Fruit_ColdStorage": (0.0, 0.99),
    "Pressure - Seed_MiniWarehouse": (101.0, 105.0)
}

# --- Sensor Simulator ---
class SensorSimulator:
    """
    simulate using Stochastic Process.
    Reference: Uhlenbeck, G. E., & Ornstein, L. S. (1930).
    """
    def __init__(self, device_info):
        self.device = device_info
        self.key = device_info['key']
        self.measure = device_info['measure']
        
        if self.key in THRESHOLDS:
            min_v, max_v = THRESHOLDS[self.key]
            self.mu = (min_v + max_v) / 2.0  # Mean reversion level
            # Sigma (Volatility): 2% of range to guarantee smoothness
            self.sigma = (max_v - min_v) * 0.02 
            # Theta (Speed of reversion) & dt (time step)
            self.theta = 0.15 
            self.dt = 0.5    
            self.current_val = random.uniform(min_v, max_v)
        else:
            self.mu = None
            self.current_val = random.uniform(20, 30)

    def next_value(self):
        # 1. Binary Sensors (Door, Power) - Discrete distribution
        # assume door normal closed (= 0), power normal on (= 1)
        if "Door" in self.measure:
            return 0 if random.random() > 0.01 else 1 # 99% Normal status (0: Door closed)
        if "Power" in self.measure:
            return 1 if random.random() > 0.01 else 0 # 99% Normal status (1: power on)
        # 2. Continuous Sensors - Ornstein-Uhlenbeck Process 
        if self.mu is not None:
            # Formula: X(t+dt) = X(t) + theta*(mu - X(t))*dt + sigma*sqrt(dt)*N(0,1)
            noise = random.gauss(0, 1)
            drift = self.theta * (self.mu - self.current_val) * self.dt
            diffusion = self.sigma * math.sqrt(self.dt) * noise
            
            # Update state
            new_val = self.current_val + drift + diffusion
            
            # Chaos Engineering: Fault Injection 
            # P = 0.5% occur abnomaly (Spike/Drop) now i use 5%
            if random.random() < 0.05:
                fault_type = random.choice(['spike', 'drop'])
                magnitude = self.sigma * 15 # fall outside normal range
                if fault_type == 'spike':
                    return round(new_val + magnitude, 2)
                else:
                    return round(new_val - magnitude, 2)
            
            self.current_val = new_val
            return round(self.current_val, 2)

        # Fallback for unknown sensors
        return round(random.uniform(0, 100), 2)

    def get_payload(self):
        val = self.next_value()
        now = datetime.now(TZ_VN)
        # OGC SensorThings API format
        return {
            "phenomenonTime": now.isoformat(timespec='milliseconds'),
            "resultTime": (now + timedelta(milliseconds=100)).isoformat(timespec='milliseconds'),
            "result": val,
            "Datastream": { "@iot.id": self.device['id'] }
        }

# --- Worker Process ---
def worker_task(worker_id, device_list_raw, mps_per_worker):
    """
    Worker send message.
    Each worker handles a subset of devices.
    mps_per_worker: messages per second for this worker
    """
    simulators = [SensorSimulator(d) for d in device_list_raw]
    
    # Kafka Config
    conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'client.id': f'gen-{worker_id}',
        'acks': '1', 
        'linger.ms': 100,
        'compression.type': 'lz4'
    }
    producer = Producer(conf)
    print(f"[Worker-{worker_id}] Activated. Managing {len(simulators)} devices.")
    
    sim_cycle = itertools.cycle(simulators)
    batch_size = 20 
    
    try:
        while True:
            start_time = time.time()
            
            for _ in range(batch_size):
                sim = next(sim_cycle)
                data = sim.get_payload()
                producer.produce(
                    TOPIC_NAME, 
                    key=str(data['Datastream']['@iot.id']).encode('utf-8'), 
                    value=json.dumps(data).encode('utf-8')
                )
            producer.poll(0)
            
            # Rate Limiter Logic: Sleep to maintain 60s frequency per device
            elapsed = time.time() - start_time
            expected_duration = batch_size / mps_per_worker
            if expected_duration > elapsed:
                time.sleep(expected_duration - elapsed)
                
    except KeyboardInterrupt:
        producer.flush()

# --- Load data ---
def load_datastreams(filepath=FILE_PATH):
    try:
        df = pd.read_csv(filepath, sep=',', encoding='utf-8-sig')
        df.columns = df.columns.str.strip()
    except Exception as e:
        print(f"[Error] Load CSV failed: {e}")
        return []

    devices = []
    # Regex: split "Temperature" and "Pharma_Warehouse" from "Temperature - Pharma_Warehouse_01 (Sensor 01)"
    clean_pattern = re.compile(r"^(?P<measure>.*?)\s-\s(?P<thing>.*?)(?:_\d+)?(?:\s\(.*\))?$")

    for idx, row in df.iterrows():
        dev_id = row.get('datastream_id')
        raw_name = str(row.get('name', '')).strip()
        match = clean_pattern.match(raw_name)
        
        if match:
            measure = match.group("measure").strip()
            thing = match.group("thing").strip()
            devices.append({
                "id": dev_id,
                "measure": measure,
                "key": f"{measure} - {thing}"
            })
    return devices




def main():
    print(f"=== NEW IOT GENERATOR: ORNSTEIN-UHLENBECK & CHAOS ENGINEERING With 2200 DataStream New===")
    devices = load_datastreams()
    if not devices: return
    
    total_devices = len(devices)

    global_mps = total_devices / SEND_INTERVAL # global messages per second
    
    print(f"Total Devices: {total_devices}")
    print(f"Cycle: {SEND_INTERVAL}s | Target Throughput: {global_mps:.2f} msg/s")
    
    chunk_size = math.ceil(total_devices / NUM_PROCESSES) # devices per worker
    mps_per_worker = global_mps / NUM_PROCESSES
    procs = []
    
    for i in range(NUM_PROCESSES):
        sub_devs = devices[i*chunk_size : (i+1)*chunk_size]
        if not sub_devs: continue
        
        p = multiprocessing.Process(target=worker_task, args=(i, sub_devs, mps_per_worker))
        p.start()
        procs.append(p)
        
    try:
        for p in procs: p.join()
    except KeyboardInterrupt:
        print("\nStopping Simulation...")
        for p in procs: p.terminate()

if __name__ == "__main__":
    main()