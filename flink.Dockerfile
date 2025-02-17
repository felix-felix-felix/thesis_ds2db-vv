FROM flink:1.19.0-scala_2.12-java8

# Create directories
RUN mkdir -p /opt/flink/lib/tmp && \
    mkdir -p /opt/flink/catalogs

# CDC and core connectors
RUN cd /opt/flink/lib && \
    wget https://repo1.maven.org/maven2/com/ververica/flink-connector-postgres-cdc/2.4.0/flink-connector-postgres-cdc-2.4.0.jar && \
    wget https://repo1.maven.org/maven2/com/ververica/flink-sql-connector-postgres-cdc/2.4.0/flink-sql-connector-postgres-cdc-2.4.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/flink/flink-connector-base/1.19.0/flink-connector-base-1.19.0.jar

# JDBC and PostgreSQL
RUN cd /opt/flink/lib && \
    wget https://repo1.maven.org/maven2/org/apache/flink/flink-sql-jdbc-driver-bundle/1.19.0/flink-sql-jdbc-driver-bundle-1.19.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar && \
    wget https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar

RUN cd /opt/flink/lib && \
    wget https://repo1.maven.org/maven2/org/apache/kafka/connect-api/2.7.0/connect-api-2.7.0.jar && \
    wget https://repo1.maven.org/maven2/org/apache/kafka/connect-json/2.7.0/connect-json-2.7.0.jar && \
    wget https://repo1.maven.org/maven2/com/ibm/icu/icu4j/4.6/icu4j-4.6.jar

RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-databind/2.14.2/jackson-databind-2.14.2.jar && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-core/2.14.2/jackson-core-2.14.2.jar && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/com/fasterxml/jackson/core/jackson-annotations/2.14.2/jackson-annotations-2.14.2.jar

COPY <<'EOF' docker-entrypoiint.sh
#!/bin/bash

# Start the Flink cluster
./bin/start-cluster.sh

# Keep the container running and handle shutdown
trap 'echo "Shutting down Flink cluster..." && ./bin/stop-cluster.sh' SIGTERM
tail -f /dev/null & wait
EOF

RUN chmod +x /docker-entrypoint.sh

#ENTRYPOINT ["/docker-entrypoint.sh"]
