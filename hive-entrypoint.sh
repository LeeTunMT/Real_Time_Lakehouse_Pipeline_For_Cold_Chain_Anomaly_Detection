#!/bin/bash
set -e

HIVE_HOME=/opt/hive

DB_TYPE="postgres"

echo "--- Waiting for Postgres to be ready (Healthcheck is trusted but verify TCP) ---"
timeout 60s bash -c "until </dev/tcp/postgres/5432; do echo 'Waiting for Postgres...'; sleep 2; done"

echo "--- Checking Hive Metastore Schema Status ---"

set +e
$HIVE_HOME/bin/schematool -dbType $DB_TYPE -info
INFO_EXIT_CODE=$?
set -e

if [ $INFO_EXIT_CODE -eq 0 ]; then
    echo ">>> Schema already exists. Skipping initialization."
else
    echo ">>> Schema not found (or incomplete). Starting Schema Initialization..."
    
    $HIVE_HOME/bin/schematool -dbType $DB_TYPE -initSchema
    
    if [ $? -eq 0 ]; then
        echo ">>> Schema initialized SUCCESSFULLY."
    else
        echo ">>> Schema initialization FAILED. Check logs above."
        exit 1
    fi
fi

echo "--- Starting Hive Metastore Service ---"
exec $HIVE_HOME/bin/hive --service metastore