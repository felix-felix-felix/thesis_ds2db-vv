#!/bin/sh
set -e

echo "Starting Flink SQL session..."
sessionHandle=$(curl -s -X POST http://flink:8083/v1/sessions | jq -r '.sessionHandle')
echo "Session: $sessionHandle"

# Save session handle to env file
echo "SESSION_HANDLE=$sessionHandle" > /scripts/.env

echo "Checking catalogs..."
curl -s -X POST "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "SHOW CATALOGS;"}' | jq

echo "Using default_catalog/default_database..."
curl -s -X POST "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "USE CATALOG default_catalog; USE default_database;"}' | jq

echo "Creating datagen table..."
create_response=$(curl -s -X POST "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{ "statement": "CREATE TABLE stream_table (stream_id INT, val STRING, `event_time` TIME);" }')


echo "$create_response" | jq

# NEW: fetch and display result of CREATE TABLE
create_op=$(echo "$create_response" | jq -r '.operationHandle')
echo "Create operation handle: $create_op"

sleep 2
echo "Fetching CREATE TABLE result..."
curl -s "http://flink:8083/v1/sessions/${sessionHandle}/operations/${create_op}/result/0" | jq

# Wait briefly for table to register
sleep 2

echo "Listing tables..."
query_response=$(curl -s -X POST "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
  -H "Content-Type: application/json" \
  --data '{"statement": "SHOW TABLES;"}')

echo "$query_response" | jq

operationHandle=$(echo "$query_response" | jq -r '.operationHandle')
echo "Operation: $operationHandle"

sleep 2
echo "Fetching result..."
curl -s "http://flink:8083/v1/sessions/${sessionHandle}/operations/${operationHandle}/result/0" | jq

