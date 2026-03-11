# # File: logic/detection_algorithm.py

# from pyflink.datastream import KeyedProcessFunction, RuntimeContext
# from pyflink.datastream.state import MapStateDescriptor
# from pyflink.common.typeinfo import Types
# import json
# import numpy as np

# # Define environment profiles with acceptable ranges for 
# # đây là bảng quy định về các ngưỡng cho từng thing_name được định nghĩa trước khi setup sensor
# # sử dụng trong job detection để lấy rule tương ứng. các sensor trong thing sẽ kế thừa rule này.
# # nếu có rule riêng thì sẽ override rule chung này.
# # phần has_more để đánh dấu có thêm các rule khác ngoài temp, hum hay không
# # here is just 
# ENV_PROFILES = {
#     "Pharma_Warehouse": {
#         "temp_range": (2.0, 8.0), "hum_range": (40.0, 70.0), "has_more": False
#     },
#     "FreshFood_Container": {
#         "temp_range": (2.0, 4.0), "hum_range": (85.0, 95.0), "has_more": False
#     },
#     "Fruit_ColdStorage": {
#         "temp_range": (1.0, 4.0), "hum_range": (90.0, 95.0), "has_more": True,
#         "co2_range": (5.0, 20.0), "o2_range": (19.0, 22.0), "ethylene_range": (0.0, 0.99)
#     },
#     "ProcessedFood_Freezer": {
#         "temp_range": (-22.0, -18.0), "hum_range": (90.0, 95.0), "has_more": False
#     },
#     "Seed_MiniWarehouse": {
#         "temp_range": (2.0, 8.0), "hum_range": (30.0, 45.0), "has_more": True,
#         "pressure_range": (101.0, 105.0)
#     },
#     "Cosmetic_ColdBox": {
#         "temp_range": (15.0, 25.0), "hum_range": (50.0, 65.0), "has_more": False
#     }
#     # Add more profiles as needed if have any scalability afterward
# }

# # [QUAN TRỌNG] Phải kế thừa KeyedProcessFunction thay vì ProcessFunction
# class DetectionProcess(KeyedProcessFunction):

#     # INIT STATE
#     def open(self, ctx: RuntimeContext):
#         # Lưu sliding window: {metric -> list of last N values}
#         self.history_state = ctx.get_map_state(
#             MapStateDescriptor(
#                 "history_state",
#                 Types.STRING(),      # metric key
#                 Types.PICKLED_BYTE_ARRAY()  # serialized python list
#             )
#         )

#         # Lưu state persistence: {metric -> (current_value, start_time)}
#         self.state_timer = ctx.get_map_state(
#             MapStateDescriptor(
#                 "state_timer",
#                 Types.STRING(),
#                 Types.PICKLED_BYTE_ARRAY()   # (current_value, start_time)
#             )
#         )

#         self.window_size = 10
#         self.z_threshold = 3.0
#         self.door_open_threshold_ms = 30_000
#         self.power_off_threshold_ms = 300_000

#     # ==========================================================
#     # HELPERS
#     # ==========================================================

#     def update_history(self, metric, value):
#         history = self.history_state.get(metric)

#         if history is None:
#             history = []

#         history.append(value)

#         if len(history) > self.window_size:
#             history = history[-self.window_size:]

#         self.history_state.put(metric, history)
#         return history

#     def check_zscore(self, metric, value):
#         history = self.history_state.get(metric)
#         if history is None or len(history) < 5:
#             return False, "Insufficient data"

#         arr = np.array(history)
#         mean = float(np.mean(arr))
#         std = float(np.std(arr))

#         if std < 0.001:
#             return False, "Stable"

#         z = (value - mean) / std
#         if abs(z) > self.z_threshold:
#             return True, f"Spike Detected (Z={z:.2f})"

#         return False, "Normal"

#     def check_hard_threshold(self, value, range_tuple):
#         if not range_tuple:
#             return False, "No Rule"
        
#         # Parse range if strictly needed, assuming list [min, max]
#         try:
#             minv, maxv = range_tuple[0], range_tuple[1]
#             if value < minv:
#                 return True, f"Low {value} < {minv}"
#             if value > maxv:
#                 return True, f"High {value} > {maxv}"
#         except:
#             pass # Invalid rule format
            
#         return False, "Normal"

#     def check_state(self, sensor_id, metric, value, threshold_ms, ctx):
#         # KeyedProcessFunction dùng context timer_service() chuẩn
#         now = ctx.timer_service().current_processing_time()

#         state = self.state_timer.get(metric)
#         if state is None:
#             # init
#             self.state_timer.put(metric, (value, now))
#             return False, "Init"

#         prev_value, start_time = state

#         if value != prev_value:
#             # reset timer
#             self.state_timer.put(metric, (value, now))
#             return False, "Reset"

#         # same state → check duration
#         elapsed = now - start_time

#         if metric == "door_state" and value == 1 and elapsed > threshold_ms:
#             return True, f"Door open too long {elapsed/1000:.1f}s"

#         if metric == "power_state" and value == 0 and elapsed > threshold_ms:
#             return True, f"Power off too long {elapsed/1000:.1f}s"

#         return False, "Normal"

#     # ==========================================================
#     # MAIN PROCESSING
#     # ==========================================================
#     # KeyedProcessFunction yêu cầu process_element(self, value, ctx)
#     def process_element(self, value, ctx):
        
#         # value là Dict đã được enrich ở bước trước
#         sensor_id = value.get("sensor_id")
#         readings = value.get("readings", {})
#         profile = value.get("profile", {}) # { "temp_range": [min, max], ... }

#         results = {
#             "sensor_id": sensor_id,
#             "timestamp": ctx.timer_service().current_processing_time(),
#             "anomalies": [],
#             "status": "OK",
#             # Giữ lại thông tin ngữ cảnh để Sink Alert hiển thị đẹp
#             "sensor_name": value.get("sensor_name"),
#             "location": value.get("location")
#         }

#         metric_map = {
#             "temp": "temp_range",
#             "hum": "hum_range",
#             "co2": "co2_range",
#             "pressure": "pressure_range",
#         }

#         # Check Numeric Metrics (Temp, Hum, Co2...)
#         for metric, val in readings.items():

#             if metric in ["door_state", "power_state"]:
#                 continue
            
#             # 1. Check Hard Threshold
#             rule_key = metric_map.get(metric)
#             rule = profile.get(rule_key) if rule_key else None
            
#             is_hard, msg_hard = self.check_hard_threshold(val, rule)

#             # 2. Check Z-Score (Spike)
#             # update_history trả về list, nhưng ta chỉ cần update state
#             self.update_history(metric, val) 
#             is_spike, msg_spike = self.check_zscore(metric, val)

#             if is_hard:
#                 results["anomalies"].append({
#                     "type": "Hard Threshold",
#                     "metric": metric,
#                     "value": val,
#                     "detail": msg_hard
#                 })
#             elif is_spike:
#                 results["anomalies"].append({
#                     "type": "Spike Detection",
#                     "metric": metric,
#                     "value": val,
#                     "detail": msg_spike
#                 })

#         # Check State Metrics (Door, Power)
#         if "door_state" in readings:
#             flag, msg = self.check_state(
#                 sensor_id, "door_state",
#                 readings["door_state"],
#                 self.door_open_threshold_ms,
#                 ctx,
#             )
#             if flag:
#                 results["anomalies"].append({
#                     "type": "Door Persistence",
#                     "metric": "door_state",
#                     "detail": msg
#                 })

#         if "power_state" in readings:
#             flag, msg = self.check_state(
#                 sensor_id, "power_state",
#                 readings["power_state"],
#                 self.power_off_threshold_ms,
#                 ctx,
#             )
#             if flag:
#                 results["anomalies"].append({
#                     "type": "Power Persistence",
#                     "metric": "power_state",
#                     "detail": msg
#                 })

#         # Chỉ yield nếu có anomalies
#         if results["anomalies"]:
#             if any(a["type"] == "Hard Threshold" for a in results["anomalies"]):
#                 results["status"] = "CRITICAL"
#             else:
#                 results["status"] = "WARNING"
            
#             yield results


import json
import logging
from datetime import datetime, timezone
from dateutil import parser as dtparser

ts = "2025-10-26T01:05:12.250+07:00"
dt = "2025-10-26T01:05:12.250+07:00"
result_time = dtparser.parse(ts).astimezone(timezone.utc)
print(result_time)
ingest_time = datetime.now(timezone.utc)
print(ingest_time)
delay = (ingest_time - result_time).total_seconds() * 1000
print(delay)