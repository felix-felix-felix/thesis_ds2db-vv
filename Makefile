DOCKER_IMAGE_NAME := flink_and_psql 
DOCKER_CONTAINER_NAME := flink_and_psql_container
DOCKERFILE := Dockerfile
PORT := 5431 

.PHONY: build
build:
	sudo docker compose up -d --build 
.PHONY: start 
start: 
	#export HOST_GATEWAY=$(ip route | awk '/default/ { print $3 }')
	docker compose up -d --add-host=host.docker.internal:host-gateway

.PHONY: flink psql

flink:
ifeq ($(strip $(script)),)
	docker exec -it sql-client /opt/sql-client/bin/sql-client.sh
else
	cat $(script)
	docker cp $(script) sql-client:/tmp/script.sql
	docker exec -it sql-client /opt/sql-client/bin/sql-client.sh -f /tmp/script.sql
endif

psql:
ifeq ($(strip $(script)),)
	docker exec -it postgres psql -U postgres -d pgdb
else
	cat $(script)
	docker cp $(script) postgres:/tmp/script.sql
	docker exec -it postgres psql -U postgres -d pgdb -f /tmp/script.sql
endif

.PHONY: clean
clean:
ifeq ($(container),)
	docker compose down -v --remove-orphans
else
	docker compose stop $(container) && docker compose rm -f $(container)
endif

.PHONY: restart
restart:
ifeq ($(container),)
		make clean && make
else
	make clean container=$(container) && docker compose up -d $(container)
endif

.PHONY: reset
reset: 
	docker compose down -v && docker compose build --no-cache &&docker compose up -d

.PHONY: flink_join 
flink_join: 
	echo "not implemented"
.PHONY: sqlline 
sqlline:
	docker exec -it sqlline-1 java -cp /sqlline.jar:/flink-sql-jdbc-driver-bundle.jar:/slf4j-api.jar:/slf4j-simple.jar sqlline.SqlLine

.PHONY: submit-flink-job
submit-flink-job:
	docker exec coordinator sh -c '\
	  response=$$(curl -s -X POST -H "Expect:" -F "jarfile=@flink-stream-app-1.0-SNAPSHOT.jar" http://jobmanager:8081/jars/upload); \
	  echo "Upload response: $$response"; \
	  jar_id=$$(echo $$response | jq -r ".filename" | awk -F"/" "{print \$$NF}"); \
	  echo "Using jar_id: $$jar_id"; \
	  sleep 2; \
	  run_response=$$(curl -s -X POST http://jobmanager:8081/jars/$$jar_id/run); \
	  echo "Job run response: $$run_response"; \
	'

.PHONY: ksqldb
ksqldb:
	docker exec -it ksqldb-cli ksql http://ksqldb-server:8088

.PHONY: join_ksql
join_ksql:
	@echo "Setting up ksqlDB streams and tables..."
	curl -X POST http://localhost:8088/ksql -H "Content-Type: application/vnd.ksql.v1+json" \
		-d '{"ksql": "'"$$(cat kafka/scripts/join.sql | tr '\n' ' ' | sed 's/"/\\"/g')"'","streamsProperties":{}}'
.PHONY: query_ksql
query_ksql:
	echo '{"ksql": "SELECT * FROM enriched_book_stream EMIT CHANGES;", "streamsProperties": {}}' | wscat -c ws://localhost:8088/query

.PHONY: enrich_kafka
enrich_kafka:
	make psql script=postgresql/scripts/setup.sql
	#docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic connect-offsets --partitions 1 --replication-factor 1 --config cleanup.policy=compact
	#docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic connect-configs --partitions 1 --replication-factor 1 --config cleanup.policy=compact
	#docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic connect-status --partitions 1 --replication-factor 1 --config cleanup.policy=compact
	docker exec -it coordinator curl -X POST -H "Content-Type: application/json" --data "@/workspace/conn/jdbc-postgres.json" http://kafka-connect:8083/connectors
	docker exec -it coordinator curl http://kafka-connect:8083/connectors
	docker exec -it kafka kafka-topics --bootstrap-server kafka:29092 --list
	make join_ksql

.PHONY: kafka_topics_list 
kafka_topics_list: 
	docker exec -it kafka  ../../bin/kafka-topics --bootstrap-server localhost:29092 --list

.PHONY: psql_side_join 
psql_side_join:
	 make psql script=postgresql/scripts/setup-kafka.sql

.PHONY: trino
trino:
	docker exec -it trino trino

.PHONY: trino_join
trino_join:
	docker exec -i trino trino --execute "\
SELECT \
  * \
FROM \
  postgres.public.books_meta AS psql \
JOIN \
  kafka.default.book_stream AS kafka \
ON \
  psql.book_id = kafka.book_id \
LIMIT 10;"

