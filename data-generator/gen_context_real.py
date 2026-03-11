import pandas as pd
import json

# THINGS

things = [
    (401, "A_CCL_Vehicle", "Vehicle carrying fruits"),
    (402, "D_CCL_Vehicle", "Vehicle carrying eggs and meat"),
    (403, "F_CCL_Vehicle", "Vehicle carrying sea foods"),
]

# OBSERVED PROPERTIES (EXISTING)

observed_properties = [
    (1, "Temperature", {"name": "Degree Celsius", "symbol": "C"}),
    (2, "Humidity", {"name": "Percent", "symbol": "%"}),
    (3, "Pressure", {"name": "HectoPascal", "symbol": "hPa"}),
    (4, "CO2", {"name": "Parts Per Million", "symbol": "ppm"}),
    (5, "O2", {"name": "Percent", "symbol": "%"}),
]

# LOCATIONS

location_rows = []
for thing_id, name, desc in things:
    location_id = thing_id - 390
    location_rows.append((
        location_id,
        f"Location_{name}",
        f"Location of {name}",
        json.dumps({
            "type": "Point",
            "coordinates": [106.7, 10.8]
        })
    ))

pd.DataFrame(
    location_rows,
    columns=["location_id", "name", "description", "location_geojson"]
).to_csv("location_real.csv", index=False)

# ======================
# THINGS
# ======================

thing_rows = []
for thing_id, name, desc in things:
    thing_rows.append((
        thing_id,
        name,
        desc,
        thing_id - 390,
        json.dumps({
            "cargo_type": name.split("_")[0],
            "platform": "CCL_Vehicle"
        })
    ))

pd.DataFrame(
    thing_rows,
    columns=["thing_id", "name", "description", "fk_location_id", "properties_json"]
).to_csv("thing_real.csv", index=False)

# SENSORS (90 TOTAL)

sensor_ranges = {
    401: range(2551, 2581),
    402: range(2581, 2611),
    403: range(2611, 2641),
}

sensor_rows = []
for thing_id, sensor_ids in sensor_ranges.items():
    for sensor_id in sensor_ids:
        idx = sensor_id - sensor_ids.start + 1
        sensor_rows.append((
            sensor_id,
            f"Node_{idx}_{things[thing_id-401][1]}",
            f"Multi-sensor node {idx} of {things[thing_id-401][2]}",
            json.dumps({
                "thing_id": thing_id,
                "node_index": idx,
                "sensor_count": 5
            })
        ))

pd.DataFrame(
    sensor_rows,
    columns=["sensor_id", "name", "description", "metadata_json"]
).to_csv("sensor_real.csv", index=False)

# DATASTREAMS

datastream_rows = []
BASE_ID = 7201
for thing_id, thing_name, _ in things:
    sensor_ids = sensor_ranges[thing_id]

    for idx, sensor_id in enumerate(sensor_ids, start=1):
        for prop_id, prop_name, unit_json in observed_properties:

            datastream_id = BASE_ID
            BASE_ID += 1

            datastream_rows.append((
                datastream_id,
                f"{prop_name} - {thing_name} (node{idx})",
                json.dumps(unit_json),
                thing_id,
                sensor_id,
                prop_id
            ))

pd.DataFrame(
    datastream_rows,
    columns=[
        "datastream_id",
        "name",
        "unit_of_measurement",
        "fk_thing_id",
        "fk_sensor_id",
        "fk_property_id"
    ]
).to_csv("datastream_real.csv", index=False)

print("Context CSV generated Successfully")