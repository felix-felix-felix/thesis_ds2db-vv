#!/bin/bash


# Start the Flink cluster (if needed, for a standalone setup)
/opt/sql-client/bin/sql-client.sh -f /opt/flink/init.sql

# Start the SQL Gateway
/opt/flink/bin/sql-gateway.sh start
#/opt/flink/bin/sql-gateway.sh start -Dsql-gateway.endpoint.rest.address=0.0.0.0

# Keep the container running
tail -f /dev/null
