#!/bin/bash

## Start a new Flink SQL Gateway session
#sessionHandle=$(docker exec sql-client curl -s -X POST http://localhost:8083/v1/sessions | jq -r '.sessionHandle')
#echo "Session: $sessionHandle"
#
## Set the catalog and database (must match the setup.sql)
#docker exec sql-client curl -s -X POST \
  #"http://localhost:8083/v1/sessions/${sessionHandle}/statements" \
  #-H "Content-Type: application/json" \
  #--data '{"statement": "USE CATALOG my_catalog; USE default_database;"}' > /dev/null
#
## Run the SELECT query
#query_response=$(docker exec sql-client curl -s -X POST \
  #"http://localhost:8083/v1/sessions/${sessionHandle}/statements" \
  #-H "Content-Type: application/json" \
  #--data '{"statement": "SHOW TABLES;"}')
#
#echo "$query_response" | jq 
#
## Extract operationHandle
#operationHandle=$(echo "$query_response" | jq -r '.operationHandle')
#echo "Operation: $operationHandle"
#
## Fetch results
#docker exec sql-client curl -s \
  #"http://localhost:8083/v1/sessions/${sessionHandle}/operations/${operationHandle}/result/0"

# Start session
sessionHandle=$(docker exec coordinator curl -s -X POST http://flink:8083/v1/sessions | jq -r '.sessionHandle')
echo "Session Handle: $sessionHandle"

# Abort if empty
if [ -z "$sessionHandle" ]; then
  echo "Failed to get session handle. Aborting."
  exit 1
fi
# Show catalogs
docker exec coordinator curl -s -X POST \
  "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "SHOW CATALOGS;"}' | jq

# Show databases in your catalog
docker exec coordinator curl -s -X POST \
  "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "SHOW DATABASES IN default_catalog;"}' | jq

# Set catalog and DB
docker exec coordinator curl -s -X POST \
  "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "USE CATALOG default_catalog; USE default_database;"}'

# Create table
docker exec coordinator curl -s -X POST \
  "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{
    "statement": "CREATE TABLE stream_table (stream_id INT, val STRING, `event_time` TIMESTAMP(3)) WITH ( \"connector\" = \"datagen\", \"rows-per-second\" = \"1\", \"fields.stream_id.kind\" = \"sequence\", \"fields.stream_id.start\" = \"1\", \"fields.stream_id.end\" = \"1000\", \"fields.val.length\" = \"10\" );"
  }'
#docker exec coordinator curl -s -X POST \
  #"http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  #-H "Content-Type: application/json" \
  #--data '{
    #"statement": "CREATE TABLE war_and_peace (row_num INT, row_len INT, row_txt STRING) WITH (\"connector\" = \"filesystem\", \"path\" = \"/tmp/data/war_and_peace.csv\", \"format\" = \"csv\")"
  #}'


# Run the SELECT query
query_response=$(docker exec coordinator curl -s -X POST \
  "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "SHOW TABLES;"}')

echo "$query_response" | jq 

# Extract operationHandle
operationHandle=$(echo "$query_response" | jq -r '.operationHandle')
echo "Operation: $operationHandle"

# Fetch results
docker exec coordinator curl -s \
  "http://flink:8083/v1/sessions/${sessionHandle}/operations/${operationHandle}/result/0"

