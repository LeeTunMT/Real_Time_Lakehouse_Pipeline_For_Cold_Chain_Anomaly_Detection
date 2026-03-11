import os
import psycopg2
import sys

DB_HOST = "localhost" # because we are running this script from host machine
DB_PORT = "5434"
DB_NAME = "iot_context_db" # Database for IoT Context Data
DB_USER = "iotuser"
DB_PASS = "iotpass"

SQL_FILE = 'create_tables.sql'
CSV_FILES = [
    'locations.csv',
    'observed_properties.csv',
    'sensors.csv',
    'things.csv',
    'datastreams.csv'
]

def get_db_connection():
    """ connection to the PostgreSQL database """
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASS
        )
        return conn
    except psycopg2.OperationalError as e:
        print(f"Error to connect to {DB_HOST}:{DB_PORT}.")
        print(f"{e}")
        sys.exit(1)

def execute_sql_file(conn, filepath):
    try:
        with conn.cursor() as cur:
            with open(filepath, 'r', encoding='utf-8') as f:
                cur.execute(f.read())
        conn.commit()
        print("Created tables successfully.")
    except Exception as e:
        print(f"Error when executing {filepath}: {e}")
        conn.rollback()
        sys.exit(1)

# def load_csv_to_table(conn, csv_filename):

#     table_name = os.path.splitext(csv_filename)[0]

#     try:
#         with conn.cursor() as cur:
#             # Disable triggers temporarily
#             cur.execute(f"ALTER TABLE {table_name} DISABLE TRIGGER ALL;")

#             with open(csv_filename, 'r', encoding='utf-8') as f:
#                 next(f)
#                 cur.copy_expert(
#                     f"COPY {table_name} FROM STDIN WITH (FORMAT CSV)", 
#                     f
#                 )

#             # Re-enable triggers after loaded
#             cur.execute(f"ALTER TABLE {table_name} ENABLE TRIGGER ALL;")
#         conn.commit()

#     except Exception as e:
#         print(e)
#         conn.rollback()
#         sys.exit(1)

def load_csv_to_table(conn, csv_filename):

    table_name = os.path.splitext(csv_filename)[0]
        
    try:
        with conn.cursor() as cur:
            with open(csv_filename, 'r', encoding='utf-8') as f:
                next(f) 
                cur.copy_expert(
                    f"COPY {table_name} FROM STDIN WITH (FORMAT CSV)", 
                    f
                )
        conn.commit()
        
    except Exception as e:
        print(e)
        conn.rollback()
        sys.exit(1)

def main():    
    all_files = [SQL_FILE] + CSV_FILES
    for f in all_files:
        if not os.path.exists(f):
            print(f"Error: cannot find {f}")
            return

    conn = get_db_connection()
    
    execute_sql_file(conn, SQL_FILE)
    
    load_csv_to_table(conn, 'locations.csv')
    load_csv_to_table(conn, 'observed_properties.csv')
    load_csv_to_table(conn, 'sensors.csv')
    load_csv_to_table(conn, 'things.csv')
    load_csv_to_table(conn, 'datastreams.csv')

    conn.close()
    print("\nSuccessfully pushed metadata to the database.")

if __name__ == "__main__":
    main()