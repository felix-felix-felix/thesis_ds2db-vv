#!/bin/bash
set -e

echo "Starting session..."
sessionHandle=$(docker exec coordinator curl --request POST http://flink:8083/v1/sessions | jq -r '.sessionHandle')
echo "Session Handle: $sessionHandle"

wait_for_completion() {
  local statement_id="$1"
  local status=""
  while [[ "$status" != "FINISHED" && "$status" != "ERROR" && "$status" != "CANCELED" ]]; do
    sleep 1
    status_response=$(docker exec coordinator curl --silent \
      "http://flink:8083/v1/sessions/${sessionHandle}/statements/${statement_id}")
    status=$(echo "$status_response" | jq -r '.status')
    echo "Status of statement $statement_id: $status"
  done

  if [[ "$status" == "ERROR" ]]; then
    echo "Statement failed:"
    echo "$status_response" | jq '.'
    exit 1
  fi
}

run_statement() {
  local query="$1"
  local response
  response=$(docker exec coordinator curl --silent --request POST \
    "http://flink:8083/v1/sessions/${sessionHandle}/statements" \
    -H "Content-Type: application/json" \
    --data "{\"statement\": \"$query\"}")
  #echo "$response" | jq
  echo "$response" | jq -r '.operationHandle'

}
fetch_results() {
  local statement_id="$1"
  local max_retries="${2:-5}"
  local retries=0

  echo "Fetching results for statement $statement_id..."

  local fetch_url="http://flink:8083/v1/sessions/${sessionHandle}/operations/${statement_id}/result/0"

  while [[ $retries -lt $max_retries && -n "$fetch_url" ]]; do
    echo "Fetching page $((retries+1)) from $fetch_url"
    response=$(docker exec coordinator curl --silent --request GET "$fetch_url")

    echo "Result page $((retries+1)):"
    echo "$response" | jq .

    # Extract nextResultUri if present
    nextResultUri=$(echo "$response" | jq -r '.nextResultUri // empty')

    # Check if there is data
    data_count=$(echo "$response" | jq '.results.data | length // 0')
    echo "Data count in this page: $data_count"

    if [[ -z "$nextResultUri" ]]; then
      echo "No more pages to fetch."
      break
    fi

    if [[ "$nextResultUri" == /* ]]; then
      fetch_url="http://flink:8083${nextResultUri}"
    else
      fetch_url="$nextResultUri"
    fi
    if [[ "$fetch_url" != "$last_fetch_url" ]]; then
      last_fetch_url="$fetch_url"
    else
      retries=$((retries + 1))
      echo "Fetch URL did not change — exiting loop to avoid repeat."
      break
    fi
    sleep 1
  done

  if [[ $retries -ge $max_retries ]]; then
    echo "Max retries ($max_retries) reached."
  fi
}

run_query() {
  local query="$1"
  echo "Running: $query"
  stmt_id=$(run_statement "$query")
  echo "stmtid : $stmt_id"
  #wait_for_completion "$stmt_id"
  
  if [[ "$query" =~ ^(SHOW|SELECT) ]]; then
    #sleep 2
    #wait_for_completion "$stmt_id"
    fetch_results "$stmt_id"
  #else
    # For others (e.g. USE, CREATE), just wait until done
    #wait_for_completion "$stmt_id"
    #sleep 2
  fi
}

#run_query "SELECT 1"

#run_query "SHOW CATALOGS"

#run_query "SHOW DATABASES IN default_catalog"

# Run USE statements separately
run_query "USE CATALOG default_catalog"

run_query "USE default_database"

run_query "CREATE TEMPORARY TABLE sink(a INT) WITH ('connector' = 'print')"

run_query "INSERT INTO sink VALUES (1), (2), (3)"

#run_query "SHOW TABLES"

run_query "CREATE TABLE stream_table ( stream_id INT, val STRING, \`event_time\` TIMESTAMP(3) ) WITH ( 'connector' = 'datagen', 'rows-per-second' = '1', 'fields.stream_id.kind' = 'sequence', 'fields.stream_id.start' = '1', 'fields.stream_id.end' = '1000', 'fields.val.length' = '10' );" 

run_query "SHOW TABLES"
#run_query "SELECT * FROM stream_table"
docker exec -it postgres psql -U postgres -d pgdb -c "
CREATE TABLE objs (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50)
);"
#INSERT INTO objs (name) VALUES
#('A'),
#('B');
#CREATE EXTENSION jdbc_fdw;
#CREATE SERVER flink_server 
#FOREIGN DATA WRAPPER jdbc_fdw
#OPTIONS (
  #drivername 'org.apache.flink.connector.jdbc.FlinkDriver',
  #url 'jdbc:flink://sql-client:8083',
  #jarfile '/usr/lib/postgresql/flink-sql-jdbc-driver-bundle-1.20.0.jar',
  #querytimeout '59'
#);
#CREATE FOREIGN TABLE stream_job (
    #value INTEGER
#)
  #SERVER flink_server
  #OPTIONS (
    #schema_name 'default_catalog.default_database',
    #table_name 'stream_job'
#);
#CREATE USER MAPPING FOR postgres
#SERVER flink_server
#OPTIONS (user '', password '');
#
