docker-compose down -v --remove-orphans
docker compose up -d --build
docker exec -it thesis_ds2db-vv-sql-gateway-1 /bin/bash -c "/opt/flink/bin/sql-client.sh -f /opt/flink/setup.sql"
