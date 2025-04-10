FROM flink:1.19.0-scala_2.12-java11

# Create CLI lib folder
COPY flink/bin/* /opt/sql-client/
RUN mkdir -p /opt/sql-client/lib

# Copy the init SQL file
COPY flink/scripts/init.sql /opt/flink/init.sql

RUN apt-get update && \
    apt-get install -y git maven 


#RUN git clone https://github.com/apache/flink-connector-jdbc.git && \
#    cd flink-connector-jdbc && \
#    mvn clean package -DskipTests 
# Download connector libraries
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-elasticsearch7/3.1.0-1.19/flink-sql-connector-elasticsearch7-3.1.0-1.19.jar || true && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.19/flink-sql-connector-kafka-3.0.2-1.19.jar || true && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-table-api-java-bridge/1.19.1/flink-table-api-java-bridge-1.19.1.jar && \
    # wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar && \
    wget -P /opt/flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.1-1.17/flink-connector-jdbc-3.1.1-1.17.jar && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-table-common/1.19.1/flink-table-common-1.19.1.jar && \
    #wget -P /opt/flink/lib https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc_2.11/1.11.6/flink-connector-jdbc_2.11-1.11.6.jar \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-json/1.19.1/flink-json-1.19.1.jar || true && \
    wget -P /opt/flink/lib/ https://jdbc.postgresql.org/download/postgresql-42.7.5.jar || true && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.19.1/flink-sql-avro-confluent-registry-1.19.0.jar || true && \
    wget -P /opt/flink/lib/ https://github.com/knaufk/flink-faker/releases/download/v0.5.3/flink-faker-0.5.3.jar || true

RUN chown flink /opt/flink/lib/*.jar

# Copy configuration
COPY flink/conf/* /opt/flink/conf/

WORKDIR /opt/sql-client

COPY flink/docker-entrypoint.sh /

RUN chmod +x /docker-entrypoint.sh

ENV SQL_CLIENT_HOME /opt/sql-client

ENTRYPOINT ["/docker-entrypoint.sh"]

