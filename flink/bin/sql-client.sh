#!/bin/bash

SQL_GATEWAY_PORT=8083
SQL_GATEWAY_HOST=sql-client
FLINK_HOME=${FLINK_HOME:-/opt/flink}
SQL_CLIENT_HOME=${SQL_CLIENT_HOME:-/opt/sql-client}

echo "Starting Flink cluster..."
${FLINK_HOME}/bin/start-cluster.sh

echo "Waiting for JobManager to be up..."
until curl -s "http://localhost:8081/overview" > /dev/null; do
  sleep 2
done
echo "Flink cluster is ready."

echo "Checking if port $SQL_GATEWAY_PORT is in use..."
PID=$(lsof -i:$SQL_GATEWAY_PORT | awk 'NR==2 {print $2}')


#if [ -n "$PID" ]; then
#  echo "Port $SQL_GATEWAY_PORT is in use by PID $PID. Killing..."
#  kill -9 $PID
#  sleep 1
#fi

echo "Starting SQL Gateway..."
${FLINK_HOME}/bin/sql-gateway.sh start -Dsql-gateway.endpoint.rest.address=$SQL_GATEWAY_HOST -Dsql-gateway.endpoint.rest.port=$SQL_GATEWAY_PORT &
GATEWAY_PID=$!

sleep 3

# Start the SQL client
${FLINK_HOME}/bin/sql-client.sh embedded "$@" \
  -l "${SQL_CLIENT_HOME}/lib" \
  gateway --endpoint http://${SQL_GATEWAY_HOST}:${SQL_GATEWAY_PORT}

