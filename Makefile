DOCKER_IMAGE_NAME := flink_and_psql 
DOCKER_CONTAINER_NAME := flink_and_psql_container
DOCKERFILE := Dockerfile
PORT := 5431 

.PHONY: build
build:
	sudo docker compose up -d --build
.PHONY: start 
start: 
	docker compose up -d
.PHONY: flink 
flink:
	docker exec -it flink /opt/sql-client/sql-client.sh
.PHONY: psql  
psql:
	docker exec -it postgres psql -U postgres -d pgdb
.PHONY: clean
clean:
	docker compose down -v --remove-orphans
.PHONY: restart 
restart: 
	make clean && make
.PHONY: reset
reset: 
	docker compose down -v && docker compose build --no-cache &&docker compose up -d

.PHONY: flink_join 
flink_join: 
	echo "not implemented"
.PHONY: sqlline 
sqlline:
	docker exec -it thesis_ds2db-vv-sqlline-1 java -cp /sqlline.jar:/flink-sql-jdbc-driver-bundle.jar:/slf4j-api.jar:/slf4j-simple.jar sqlline.SqlLine


