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
	docker exec -it thesis_ds2db-vv-sqlline-1 java -cp /sqlline.jar:/flink-sql-jdbc-driver-bundle.jar:/slf4j-api.jar:/slf4j-simple.jar sqlline.SqlLine


