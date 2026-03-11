import os
import psycopg2
import sys

DB_HOST = "localhost"
DB_PORT = "5434"
DB_NAME = "iot_context_db"
DB_USER = "iotuser"
DB_PASS = "iotpass"

CSV_FILES = [
    'location_real.csv',
    'sensor_real.csv',
    'thing_real.csv',
    'datastream_real.csv'
]

# mapping: csv file -> table name
TABLE_MAPPING = {
    'location_real.csv': 'locations',
    'sensor_real.csv': 'sensors',
    'thing_real.csv': 'things',
    'datastream_real.csv': 'datastreams'
}

def get_db_connection():
    try:
        return psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASS
        )
    except psycopg2.OperationalError as e:
        print(e)
        sys.exit(1)

def load_csv_to_table(conn, csv_filename, table_name):
    try:
        with conn.cursor() as cur:
            with open(csv_filename, 'r', encoding='utf-8') as f:
                next(f)  # skip header
                cur.copy_expert(
                    f"""
                    COPY {table_name}
                    FROM STDIN
                    WITH (
                        FORMAT CSV
                    )
                    """,
                    f
                )
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(e)
        sys.exit(1)

def main():
    # check files
    for f in CSV_FILES:
        if not os.path.exists(f):
            return

    conn = get_db_connection()

    for csv_file in CSV_FILES:
        table_name = TABLE_MAPPING[csv_file]
        load_csv_to_table(conn, csv_file, table_name)

    conn.close()
    print("\n All real data successfully loaded.")

if __name__ == "__main__":
    main()
