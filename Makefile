DOCKER_IMAGE_NAME := flink_and_psql 
DOCKER_CONTAINER_NAME := flink_and_psql_container
DOCKERFILE := Dockerfile
PORT := 5431 

.PHONY: build
build:
	docker build -t $(DOCKER_IMAGE_NAME) .

.PHONY: run
run:
	docker run -d --name flink_and_psql_container -p 5432:5432 -p 8081:8081 flink_and_psql
	#docker run -d --name flink_and_psql_container -p 5432:5432 -p 8081:8081 --user 999:999 flink_and_psql

.PHONY: start 
start:
	docker start $(DOCKER_CONTAINER_NAME) 
.PHONY: stop
stop:
	docker stop $(DOCKER_CONTAINER_NAME)

.PHONY: rm
rm:
	docker rm $(DOCKER_CONTAINER_NAME)

.PHONY: rmi
rmi:
	docker rmi $(DOCKER_IMAGE_NAME)

.PHONY: restart
restart: stop rm run

.PHONY: clean
clean: stop rm rmi

.PHONY: psql
psql:
	docker exec -it $(DOCKER_CONTAINER_NAME) psql -U postgres

.PHONY: bash
bash:
	docker exec -it $(DOCKER_CONTAINER_NAME) /bin/bash

