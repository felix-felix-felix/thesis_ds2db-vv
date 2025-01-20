#!/bin/bash

# Start PostgreSQL
service postgresql start

# Wait for PostgreSQL to be ready
until pg_isready -U "$POSTGRES_USER"; do
  echo "Waiting for PostgreSQL to start..."
  sleep 2
done

echo "PostgreSQL is up and running."

# Start Flink job
start-service.sh
flink run /flink/stream-job.jar & 

# Keep the container running
tail -f /dev/null
