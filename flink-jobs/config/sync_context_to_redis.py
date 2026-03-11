import json
import psycopg2
import redis
from pipeline_config import Config

def build_context_for_datastream(pg_cursor, ds_id):
    pg_cursor.execute("""
        SELECT
            ds.datastream_id,
            ds.name,
            ds.unit_of_measurement,

            t.thing_id, t.name, t.properties_json,
            s.sensor_id, s.name, s.metadata_json,
            l.location_id, l.name, l.location_geojson,
            p.property_id, p.name, p.description
        FROM datastreams ds
        JOIN things t ON ds.fk_thing_id = t.thing_id
        JOIN sensors s ON ds.fk_sensor_id = s.sensor_id
        JOIN locations l ON t.fk_location_id = l.location_id
        JOIN observed_properties p ON ds.fk_property_id = p.property_id
        WHERE ds.datastream_id = %s
    """, (ds_id,))

    row = pg_cursor.fetchone()
    if not row:
        return None

    (
        ds_id, ds_name, unit_json,
        thing_id, thing_name, thing_props,
        sensor_id, sensor_name, sensor_meta,
        loc_id, loc_name, loc_geo,
        prop_id, prop_name, prop_desc
    ) = row

    return {
        "datastream_id": ds_id,
        "datastream_name": ds_name,
        "unit": unit_json.get("symbol") if unit_json else None,

        "sensor_id": sensor_id,
        "sensor_name": sensor_name,
        "sensor_metadata": sensor_meta,

        "thing_id": thing_id,
        "thing_name": thing_name,
        "thing_properties": thing_props,

        "location_id": loc_id,
        "location_name": loc_name,
        "location_geojson": loc_geo,

        "property_id": prop_id,
        "property_name": prop_name,
        "property_description": prop_desc
    }


def fetch_all(cursor, query):
    cursor.execute(query)
    return cursor.fetchall()


def sync_context_to_redis():
    print("SYNC START: Reading PostgreSQL metadata...")

    # connect to postgres
    pg_conn = psycopg2.connect(
        host=Config.PG_HOST,
        port=Config.PG_PORT,
        dbname=Config.PG_DB,
        user=Config.PG_USER,
        password=Config.PG_PASS
    )
    pg_cursor = pg_conn.cursor()

    # connect to redis
    r = redis.Redis(
        host=Config.REDIS_HOST_local,
        port=Config.REDIS_PORT,
        db=Config.REDIS_DB,
        decode_responses=True
    )

    pg_cursor.execute("SELECT datastream_id FROM datastreams")
    datastream_ids = [row[0] for row in pg_cursor.fetchall()]

    for ds_id in datastream_ids:
        context = build_context_for_datastream(pg_cursor, ds_id)
        if context:
            r.set(f"context:{ds_id}", json.dumps(context))
            print(f" → Redis SET context:{ds_id}")


    print("SYNC DONE.")

    pg_cursor.close()
    pg_conn.close()


if __name__ == "__main__":
    sync_context_to_redis()