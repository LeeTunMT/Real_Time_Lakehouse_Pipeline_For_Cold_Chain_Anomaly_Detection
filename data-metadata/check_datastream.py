import pandas as pd 

ds = pd.read_csv('/Users/letuanminhthanh/Desktop/project/data-metadata/datastreams.csv', sep=',', header=0)
# use regex to filter datastream names, which contain Temperature, Humidity, Pressure, CO2, O2, Ethylene, Door State, Power State on the first string of "name" column
list_id_temprature = ds[ds['name'].str.contains(r'^Temperature', case=False, na=False)]['datastream_id'].tolist()
list_id_humidity = ds[ds['name'].str.contains(r'^Humidity', case=False, na=False)]['datastream_id'].tolist()
list_id_pressure = ds[ds['name'].str.contains(r'^Pressure', case=False, na=False)]['datastream_id'].tolist()
list_id_co2 = ds[ds['name'].str.contains(r'^CO2', case=False, na=False)]['datastream_id'].tolist()
list_id_o2 = ds[ds['name'].str.contains(r'^O2', case=False, na=False)]['datastream_id'].tolist()
list_id_etylene = ds[ds['name'].str.contains(r'^Ethylene', case=False, na=False)]['datastream_id'].tolist()
list_id_doorstate = ds[ds['name'].str.contains(r'^Door State', case=False, na=False)]['datastream_id'].tolist()
list_id_powerstate = ds[ds['name'].str.contains(r'^Power State', case=False, na=False)]['datastream_id'].tolist()
print (sum([len(list_id_temprature), len(list_id_humidity), len(list_id_pressure), len(list_id_co2), len(list_id_o2), len(list_id_etylene), len(list_id_doorstate), len(list_id_powerstate)]))
list_id_temprature, list_id_humidity, list_id_pressure, list_id_co2, list_id_o2, list_id_etylene, list_id_doorstate, list_id_powerstate

# Pharma_Warehouse FreshFood_Container Fruit_ColdStorage ProcessedFood_Freezer Seed_MiniWarehouse Cosmetic_ColdBox
# use regex to filter datastream names, which contain Pharma Warehouse on the midle string of "name" column
list_id_pharma_warehouse = ds[ds['name'].str.contains(r'Pharma_Warehouse', case=False, na=False)]['datastream_id'].tolist()
list_id_freshfood_container = ds[ds['name'].str.contains(r'FreshFood_Container', case=False, na=False)]['datastream_id'].tolist()
list_id_fruit_coldstorage = ds[ds['name'].str.contains(r'Fruit_ColdStorage', case=False, na=False)]['datastream_id'].tolist()
list_id_processedfood_freezer = ds[ds['name'].str.contains(r'ProcessedFood_Freezer', case=False, na=False)]['datastream_id'].tolist()
list_id_seed_miniwarehouse = ds[ds['name'].str.contains(r'Seed_MiniWarehouse', case=False, na=False)]['datastream_id'].tolist()
list_id_cosmetic_coldbox = ds[ds['name'].str.contains(r'Cosmetic_ColdBox', case=False, na=False)]['datastream_id'].tolist()
print (sum([len(list_id_pharma_warehouse), len(list_id_freshfood_container), len(list_id_fruit_coldstorage), len(list_id_processedfood_freezer), len(list_id_seed_miniwarehouse), len(list_id_cosmetic_coldbox)]))
