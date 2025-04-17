#!/bin/bash
set -e

DBTYPE=${HIVE_DBTYPE:-postgres}
SKIP_SCHEMA_INIT=${SKIP_SCHEMA_INIT:-true}

export HIVE_CONF_DIR=/opt/hive/conf
export HADOOP_CLIENT_OPTS=" -Xmx1G "

if [[ "${SKIP_SCHEMA_INIT}" == false ]]; then
  /opt/hive/bin/schematool -dbType ${DBTYPE} -initSchema
  if [ $? -eq 0 ]; then
    echo "Schema initialization successful!"
  else
    echo "Schema initialization failed!"
    exit 1
  fi
fi

echo "Starting Hive Metastore Servr"
/opt/hive/bin/hive --service metastore &
METASTORE_PID=$!

echo "Waiting for metastore to be ready..."
for i in {1..30}; do
  if nc -z localhost 9083; then
    echo "Metastore is ready!"
    wait $METASTORE_PID
    exit 0
  fi
  echo "Waiting for metastore to start... ($i/30)"
  sleep 2
done

echo "Metastore failed to start within the expected time"
exit 1

