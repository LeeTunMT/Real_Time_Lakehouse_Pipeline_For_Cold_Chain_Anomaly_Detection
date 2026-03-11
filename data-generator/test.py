# import pandas as pd 
# import re
# df = pd.read_csv('./data-metadata/datastreams.csv', sep=',', encoding='utf-8-sig')
# df.columns = df.columns.str.strip()
# clean_pattern = re.compile(r"^(?P<measure>.*?)\s-\s(?P<thing>.*?)(?:_\d+)?(?:\s\(.*\))?$")
# devices = []
# for idx, row in df.iterrows():
#         dev_id = row.get('datastream_id')
#         raw_name = str(row.get('name', '')).strip()
#         match = clean_pattern.match(raw_name)

#         if match:
#             measure = match.group("measure").strip()
#             thing = match.group("thing").strip()
#             devices.append({
#                 "id": dev_id,
#                 "measure": measure,
#                 "key": f"{measure} - {thing}"
#             })
# print(devices[0:10])


from scipy.io import loadmat
mat_data1 = loadmat("/Users/letuanminhthanh/Desktop/project/data-generator/journal.pone.0315322.s001.mat")
mat_data2 = loadmat("/Users/letuanminhthanh/Desktop/project/data-generator/journal.pone.0315322.s002.mat")
mat_data3 = loadmat("/Users/letuanminhthanh/Desktop/project/data-generator/journal.pone.0315322.s003.mat")
import pandas as pd
df1 = pd.DataFrame(mat_data1['data'])
df2 = pd.DataFrame(mat_data2['data'])
df3 = pd.DataFrame(mat_data3['data'])

for j in range(30):
    count = 0
    for i in range (df2.shape[0]):
        if df3[j][i] > -16:
            count += 1
    print(f"Count of abnormal temperature Node {j}: ", count)

