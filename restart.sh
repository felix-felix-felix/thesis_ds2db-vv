docker-compose down -v --remove-orphans
docker compose up -d --build
docker exec -it sql-client /bin/bash -c "/opt/sql-client/sql-client.sh -f /opt/flink/setup.sql"
