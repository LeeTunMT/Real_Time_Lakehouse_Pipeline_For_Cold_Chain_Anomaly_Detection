# logic/detection_algorithm.py (MapState KeyedProcessFunction — revised)
from pyflink.datastream import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import MapStateDescriptor
from pyflink.common.typeinfo import Types
import time
import json
import math
import numpy as np
from logic.take_rule_range import ENV_PROFILES, get_environment_profile

class DetectionProcess(KeyedProcessFunction):

    def open(self, ctx: RuntimeContext):
        # history_state: map metric -> python list (sliding window)
        self.history_state = ctx.get_map_state(
            MapStateDescriptor(
                "history_state",
                Types.STRING(), 
                Types.PICKLED_BYTE_ARRAY()
            )
        )

        # state_timer: map metric -> tuple (current_value, start_time_ms)
        self.state_timer = ctx.get_map_state(
            MapStateDescriptor(
                "state_timer",
                Types.STRING(),
                Types.PICKLED_BYTE_ARRAY()
            )
        )

        # parameters
        self.window_size = 10
        self.min_history_for_z = 5
        self.z_threshold = 3.0

        # persistence thresholds (ms)
        self.door_open_threshold_ms = 30_000
        self.power_off_threshold_ms = 300_000

    # -------- helpers ----------
    def _append_history(self, metric: str, value: float):
        lst = self.history_state.get(metric)
        lst = lst if lst else []
        lst.append(value)
        if len(lst) > self.window_size:
            lst = lst[-self.window_size:]
        self.history_state.put(metric, lst)
        return lst

    def _compute_z(self, metric: str, value: float):
        lst = self.history_state.get(metric)
        if not lst or len(lst) < self.min_history_for_z:
            return False, "Insufficient data"
        arr = np.array(lst, dtype=float)
        mean, std = float(arr.mean()), float(arr.std())
        if std < 1e-6:
            return False, "Stable"
        z = (value - mean) / std
        if abs(z) > self.z_threshold:
            return True, f"Spike Detected (Z={z:.2f})"
        return False, "Normal"

    def _check_hard(self, value, range_tuple):
        if value is None or range_tuple is None:
            return False, "No rule"
        minv, maxv = float(range_tuple[0]), float(range_tuple[1])
        if value < minv:
            return True, f"Low Violation: {value} < {minv}"
        if value > maxv:
            return True, f"High Violation: {value} > {maxv}"
        return False, "Normal"

    def _check_persistence(self, metric: str, value, threshold_ms: int, ctx):
        now = ctx.timer_service().current_processing_time()
        state = self.state_timer.get(metric)

        if state is None:
            self.state_timer.put(metric, (value, now))
            return False, "Initialized"

        prev_val, start_time = state
        if value != prev_val:
            # reset
            self.state_timer.put(metric, (value, now))
            return False, "State changed"

        elapsed = now - start_time
        if metric == "door_state" and int(value) == 1 and elapsed > threshold_ms:
            return True, f"Door OPEN too long ({elapsed/1000:.1f}s)"
        if metric == "power_state" and int(value) == 0 and elapsed > threshold_ms:
            return True, f"Power OFF too long ({elapsed/1000:.1f}s)"

        return False, "Normal"

    # -------- main ----------
    def process_element(self, value, ctx):

        sensor_id = value.get("sensor_id")
        readings = value.get("readings", {}) or {}

        # ---- resolve profile to apply ----
        profile = {}

        # priority 1 = explicit thing_name from enriched
        thing_name = value.get("thing_name")

        profile = get_environment_profile(thing_name)
        
        # ---- prepare output alert format ----
        out = {
            "sensor_id": sensor_id,
            "datastream_id": value.get("datastream_id"),        # important
            "sensor_name": value.get("sensor_name"),
            "thing_name": thing_name,
            "location": value.get("location"),
            "timestamp": value.get("timestamp"),
            "result_time": value.get("result_time"),
            "ingest_at": value.get("ingest_at"),
            "trigger_ts_ms": ctx.timer_service().current_processing_time(),
            "anomalies": [],
            "status": "OK",
        }

        # ---- HARD CHECK ----
        hard_violation = False
        for metric, raw_val in readings.items():
            if metric in ("Door State", "Power State"):
                continue

            try:
                val = float(raw_val)
            except:
                continue

            range_key = {
                "Temperature": "temp_range",
                "Humidity": "hum_range",
                "Pressure": "pressure_range",
                "CO2": "co2_range",
                "O2": "o2_range",
                "Ethylene": "ethylene_range"
            }.get(metric)

            rule = profile.get(range_key) if range_key else None
            is_hard, msg = self._check_hard(val, rule)

            if is_hard:
                hard_violation = True
                out["anomalies"].append({
                    "type": "Hard Threshold",
                    "metric": metric,
                    "value": val,
                    "detail": msg
                })

        # ---- Z-score spike layer ----
        for metric, raw_val in readings.items():
            if metric in ("Door State", "Power State"):
                continue
            try:
                val = float(raw_val)
            except:
                continue

            self._append_history(metric, val)

            # skip if hard already triggered
            if any(a["metric"] == metric and a["type"] == "Hard Threshold"
                   for a in out["anomalies"]):
                continue

            is_spike, msg = self._compute_z(metric, val)
            if is_spike:
                out["anomalies"].append({
                    "type": "Statistical Spike",
                    "metric": metric,
                    "value": val,
                    "detail": msg
                })

        # ---- Persistence (door/power) ----
        if "Door State" in readings:
            try: val = int(readings["Door State"])
            except: val = None

            if val is not None:
                flag, msg = self._check_persistence("Door State", val,
                                                    self.door_open_threshold_ms, ctx)
                if flag:
                    out["anomalies"].append({
                        "type": "Door Persistence",
                        "metric": "Door State",
                        "value": val,
                        "detail": msg
                    })

        if "Power State" in readings:
            try: val = int(readings["Power State"])
            except: val = None

            if val is not None:
                flag, msg = self._check_persistence("Power State", val,
                                                    self.power_off_threshold_ms, ctx)
                if flag:
                    out["anomalies"].append({
                        "type": "Power Persistence",
                        "metric": "Power State",
                        "value": val,
                        "detail": msg
                    })

        # ---- finalize status ----
        if out["anomalies"]:
            if any(a["type"] == "Hard Threshold" for a in out["anomalies"]):
                out["status"] = "CRITICAL"
            else:
                out["status"] = "WARNING"

            yield out