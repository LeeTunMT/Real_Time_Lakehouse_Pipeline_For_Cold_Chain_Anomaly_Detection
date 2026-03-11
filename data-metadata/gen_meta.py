import csv
import json
import os

print("Starting metadata generation for 5 CSV files...")

LOCATIONS_FILE = 'locations.csv'
THINGS_FILE = 'things.csv'
SENSORS_FILE = 'sensors.csv'
OBSERVED_PROPERTIES_FILE = 'observed_properties.csv'
DATASTREAMS_FILE = 'datastreams.csv'

global_thing_id_counter = 101
global_sensor_id_counter = 1001
global_datastream_id_counter = 5001

# Gen Meta Configuration
# 10 Locations in Ho Chi Minh City
LOCATIONS = [
    ("Ben Nghe Ward", "District 1. Administrative and economic center."),
    ("Ben Thanh Ward", "District 1. Ben Thanh Market area, tourist center."),
    ("Da Kao Ward", "District 1. Residential and office area."),
    ("Thao Dien Ward", "Thu Duc City. High-end residential area, many small cold stores."),
    ("An Phu Ward", "Thu Duc City. Residential and commercial area."),
    ("Linh Trung Ward", "Thu Duc City. Linh Trung Export Processing Zone."),
    ("Tan Thuan Dong Ward", "District 7. Tan Thuan Export Processing Zone."),
    ("Ward 15", "Tan Binh District. Area near the airport, logistics hub."),
    ("Ward 12", "District 10. Central, densely populated area."),
    ("Hiep Thanh Ward", "District 12. Warehouse and industrial area.")
]

# 8 Observed Properties
OBSERVED_PROPERTIES = {
    "Temperature": {
        "id": 1,
        "desc": "The temperature of the substance or environment.",
        "uri": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html#DegreeCelsius",
        "unit": {"name": "Degree Celsius", "symbol": "C"}
    },
    "Humidity": {
        "id": 2,
        "desc": "The relative humidity of the air.",
        "uri": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html#Percent",
        "unit": {"name": "Percent", "symbol": "%"}
    },
    "Pressure": {
        "id": 3,
        "desc": "Atmospheric pressure or internal container pressure.",
        "uri": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html#HectoPascal",
        "unit": {"name": "HectoPascal", "symbol": "hPa"}
    },
    "CO2": {
        "id": 4,
        "desc": "Concentration of Carbon Dioxide gas.",
        "uri": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html#PartsPerMillion",
        "unit": {"name": "Parts Per Million", "symbol": "ppm"}
    },
    "O2": {
        "id": 5,
        "desc": "Concentration of Oxygen gas.",
        "uri": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html#Percent",
        "unit": {"name": "Percent", "symbol": "%"}
    },
    "Ethylene": {
        "id": 6,
        "desc": "Concentration of Ethylene gas, affecting fruit ripening.",
        "uri": "http://www.qudt.org/qudt/owl/1.0.0/unit/Instances.html#PartsPerBillion",
        "unit": {"name": "Parts Per Billion", "symbol": "ppb"}
    },
    "Door State": {
        "id": 7,
        "desc": "The open or closed state of the cold storage door.",
        "uri": "urn:my:defs:door_state",
        "unit": {"name": "State", "symbol": ""}
    },
    "Power State": {
        "id": 8,
        "desc": "The ON or OFF state of the power source/battery.",
        "uri": "urn:my:defs:power_state",
        "unit": {"name": "State", "symbol": ""}
    }
}

# Sensor Models and the properties they measure
SENSOR_MODELS = {
    # Model Name: (Description, [List of properties measured])
    "MultiSensorNode": ("Multi-variable Node (T, RH)", ["Temperature", "Humidity"]),
    "CO2_Module": ("Specialized Gas Module (CO2)", ["CO2"]),
    "O2_Module": ("Specialized Gas Module (O2)", ["O2"]),
    "Ethylene_Module": ("Specialized Gas Module (Ethylene)", ["Ethylene"]),
    "PressureSensor": ("Pressure Sensor", ["Pressure"]),
    "DoorSensor": ("Door Sensor (Magnetic Switch)", ["Door State"]),
    "VoltageSensor": ("Voltage/Power Sensor", ["Power State"]),
    "CoreProbeSensor": ("Core Product Probe (Measures Temperature)", ["Temperature"])
}

# Sensor "loadout" configuration for each Thing type
THING_LOADOUTS = {
    "Pharmaceuticals": {
        "base_name": "Pharma_Warehouse",
        "desc": "Specialized warehouse for pharmaceuticals and medical supplies.",
        "sensors": [("MultiSensorNode", 2), ("CoreProbeSensor", 2), ("VoltageSensor", 1)]
    },
    "Fresh_Foods": {
        "base_name": "FreshFood_Container",
        "desc": "40ft reefer container for fresh foods (meat, seafood).",
        "sensors": [("MultiSensorNode", 4), ("CoreProbeSensor", 2), ("DoorSensor", 1), ("VoltageSensor", 1)]
    },
    "Fruits_Vegetables": {
        "base_name": "Fruit_ColdStorage",
        "desc": "Cold storage for fruits and vegetables.",
        "sensors": [("MultiSensorNode", 3), ("CO2_Module", 1), ("O2_Module", 1), ("Ethylene_Module", 1), ("CoreProbeSensor", 2)]
    },
    "Processed_Foods": {
        "base_name": "ProcessedFood_Freezer",
        "desc": "Freezer/cold room for processed and frozen foods.",
        "sensors": [("MultiSensorNode", 2), ("VoltageSensor", 1), ("DoorSensor", 1)]
    },
    "Special_Materials": {
        "base_name": "Seed_MiniWarehouse",
        "desc": "Mini-warehouse for seeds and probiotics.",
        "sensors": [("MultiSensorNode", 1), ("VoltageSensor", 1), ("PressureSensor", 1)]
    },
    "Cosmetics": {
        "base_name": "Cosmetic_ColdBox",
        "desc": "Specialized cold box for cosmetics.",
        "sensors": [("MultiSensorNode", 1), ("CoreProbeSensor", 1), ("VoltageSensor", 1)]
    }
}

# --- 4. CSV WRITER (Helper Function) ---
def write_csv(data, filepath, headers):
    """Writes a list of dictionaries to a CSV file."""
    try:
        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=headers)
            writer.writeheader()
            writer.writerows(data)
    except IOError as e:
        print(f"ERROR: Could not write file {filepath}. Error: {e}")
        return False
    return True

def generate_locations_and_properties():
    """Generates the two static files: locations.csv and observed_properties.csv"""
    
    # Generate Locations
    locations_data = []
    headers_loc = ['location_id', 'name', 'description', 'location_geojson']
    for i, (name, desc) in enumerate(LOCATIONS, 1):
        locations_data.append({
            'location_id': i,
            'name': name,
            'description': desc,
            'location_geojson': json.dumps({"type": "Point", "coordinates": "[placeholder]"})
        })
    write_csv(locations_data, LOCATIONS_FILE, headers_loc)
    print(f"-> Created: {LOCATIONS_FILE} ({len(locations_data)} rows)")
    
    # Generate Observed Properties
    properties_data = []
    headers_prop = ['property_id', 'name', 'description', 'definition_uri']
    # Create a map for later lookup of property_id and unit
    prop_lookup_map = {} 
    
    for name, details in OBSERVED_PROPERTIES.items():
        properties_data.append({
            'property_id': details['id'],
            'name': name,
            'description': details['desc'],
            'definition_uri': details['uri']
        })
        # Save lookup info
        prop_lookup_map[name] = {
            "id": details['id'],
            "unit": json.dumps(details['unit'])
        }
        
    write_csv(properties_data, OBSERVED_PROPERTIES_FILE, headers_prop)
    print(f"-> Created: {OBSERVED_PROPERTIES_FILE} ({len(properties_data)} rows)")
    
    return prop_lookup_map, len(locations_data)


def generate_things_sensors_datastreams(prop_map, num_locations):
    """
    Generates the three dynamic, related files: things.csv, sensors.csv, and datastreams.csv
    This function uses nested loops to ensure Foreign Keys (FKs) are linked correctly.
    """
    global global_thing_id_counter, global_sensor_id_counter, global_datastream_id_counter
    
    things_data = []
    sensors_data = []
    datastreams_data = []
    
    headers_thing = ['thing_id', 'name', 'description', 'fk_location_id', 'properties_json']
    headers_sensor = ['sensor_id', 'name', 'description', 'metadata_json']
    headers_ds = ['datastream_id', 'name', 'unit_of_measurement', 'fk_thing_id', 'fk_sensor_id', 'fk_property_id']
    
    SAMPLES_PER_TYPE = 50     # This variable controls how many samples per Thing type to create
    
    # Main generation loop
    for cargo_type, loadout in THING_LOADOUTS.items():
        
        # Loop 1: Create 50 sample Things for this type
        for i in range(1, SAMPLES_PER_TYPE + 1):
            current_thing_id = global_thing_id_counter
            thing_name = f"{loadout['base_name']}_{i:02d}"
            
            # Evenly distribute locations
            current_location_id = (i % num_locations) + 1
            
            # Create row for things.csv
            things_data.append({
                'thing_id': current_thing_id,
                'name': thing_name,
                'description': loadout['desc'],
                'fk_location_id': current_location_id,
                'properties_json': json.dumps({"cargo_type": cargo_type, "internal_id": f"T-{current_thing_id}"})
            })
            global_thing_id_counter += 1
            
            # Loop 2: Create Sensors for this specific Thing
            sensor_models_to_create = loadout['sensors']
            
            for sensor_model_name, count in sensor_models_to_create:
                
                # Loop 3: Create the required number (count) of physical sensors
                for _ in range(count):
                    current_sensor_id = global_sensor_id_counter
                    model_desc, properties_measured = SENSOR_MODELS[sensor_model_name]
                    
                    # Create row for sensors.csv
                    sensors_data.append({
                        'sensor_id': current_sensor_id,
                        'name': f"{sensor_model_name}-{current_sensor_id}",
                        'description': model_desc,
                        'metadata_json': json.dumps({"model": sensor_model_name, "installed_on_thing_id": current_thing_id})
                    })
                    global_sensor_id_counter += 1
                    
                    # Loop 4: Create Datastreams for each property this sensor measures
                    for prop_name in properties_measured:
                        current_datastream_id = global_datastream_id_counter
                        prop_details = prop_map[prop_name]
                        
                        # Create row for datastreams.csv
                        datastreams_data.append({
                            'datastream_id': current_datastream_id,
                            'name': f"{prop_name} - {thing_name} (Sensor {current_sensor_id})",
                            'unit_of_measurement': prop_details['unit'],
                            'fk_thing_id': current_thing_id,
                            'fk_sensor_id': current_sensor_id,
                            'fk_property_id': prop_details['id']
                        })
                        global_datastream_id_counter += 1

    # Write all three dynamic files to CSV
    write_csv(things_data, THINGS_FILE, headers_thing)
    print(f"-> Created: {THINGS_FILE} ({len(things_data)} rows)")
    
    write_csv(sensors_data, SENSORS_FILE, headers_sensor)
    print(f"-> Created: {SENSORS_FILE} ({len(sensors_data)} rows)")
    
    write_csv(datastreams_data, DATASTREAMS_FILE, headers_ds)
    print(f"-> Created: {DATASTREAMS_FILE} ({len(datastreams_data)} rows)")


def main():
    if not os.path.exists('.'):
        os.makedirs('.')
        
    # Generate static files first (Locations, Properties)
    prop_map, num_locations = generate_locations_and_properties()
    
    # Generate dynamic files (Things, Sensors, Datastreams)
    generate_things_sensors_datastreams(prop_map, num_locations)
    
    print("\nComplete! 5 CSV files have been generated.")
    print(f"Total Things: {global_thing_id_counter - 101}")
    print(f"Total Sensors: {global_sensor_id_counter - 1001}")
    print(f"Total Datastreams: {global_datastream_id_counter - 5001}")

if __name__ == "__main__":
    main()