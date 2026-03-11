import psycopg2
import select
import redis
import json

from pipeline_config import Config
from sync_context_to_redis import build_context_for_datastream

print("Starting metadata listener...")

pg_conn = psycopg2.connect(
    host=Config.PG_HOST,
    port=Config.PG_PORT,
    dbname=Config.PG_DB,
    user=Config.PG_USER,
    password=Config.PG_PASS
)
pg_conn.set_isolation_level(
    psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT
)
pg_cursor = pg_conn.cursor()
pg_cursor.execute("LISTEN metadata_changed;")

r = redis.Redis(
    host=Config.REDIS_HOST_local,
    port=Config.REDIS_PORT,
    db=Config.REDIS_DB
)

def find_affected_datastreams(cur, table, obj_id):
    if table == "datastreams":
        return [obj_id]

    if table == "things":
        cur.execute("SELECT datastream_id FROM datastreams WHERE fk_thing_id = %s", (obj_id,))
    elif table == "sensors":
        cur.execute("SELECT datastream_id FROM datastreams WHERE fk_sensor_id = %s", (obj_id,))
    elif table == "observed_properties":
        cur.execute("SELECT datastream_id FROM datastreams WHERE fk_property_id = %s", (obj_id,))
    elif table == "locations":
        cur.execute("""
            SELECT ds.datastream_id
            FROM datastreams ds
            JOIN things t ON ds.fk_thing_id = t.thing_id
            WHERE t.fk_location_id = %s
        """, (obj_id,))
    else:
        return []

    return [r[0] for r in cur.fetchall()]

print("Listening on channel: metadata_changed")

while True:
    if select.select([pg_conn], [], [], 5) == ([], [], []):
        continue

    pg_conn.poll()
    while pg_conn.notifies:
        notify = pg_conn.notifies.pop(0)
        payload = json.loads(notify.payload)

        table = payload["table"]
        op = payload["operation"]
        obj_id = payload["id"]

        if op == "DELETE" and table == "datastreams":
            r.delete(f"context:{obj_id}")
            print(f"Deleted Redis context:{obj_id}")
            continue

        ds_ids = find_affected_datastreams(pg_cursor, table, obj_id)
        for ds_id in ds_ids:
            context = build_context_for_datastream(pg_cursor, ds_id)
            if context:
                r.set(f"context:{ds_id}", json.dumps(context))
                print(f"Updated Redis context:{ds_id}")
