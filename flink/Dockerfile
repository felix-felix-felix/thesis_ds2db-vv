FROM flink:1.19.1-scala_2.12-java11


ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y build-essential git wget unzip

RUN apt-get update && \
    apt-get install -y git maven openjdk-11-jdk lsof 
#
#RUN wget https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz && \
    #tar -xzf hadoop-3.3.6.tar.gz && \
    #cp hadoop-3.3.6/share/hadoop/client/*.jar /opt/flink/lib/ && \
    ##cp -r hadoop-3.3.6/share/hadoop/ /tmp/
##    cp hadoop-3.3.6/share/hadoop/common/*.jar /opt/flink/lib/ && \
##    cp hadoop-3.3.6/share/hadoop/hdfs/*.jar /opt/flink/lib/ && \
    #rm -rf hadoop-3.3.6*
#
#RUN git clone https://github.com/apache/flink-connector-jdbc.git && \
#    cd flink-connector-jdbc && \
#    mvn clean package -DskipTests 
# Download connector libraries
RUN wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-elasticsearch7/3.1.0-1.19/flink-sql-connector-elasticsearch7-3.1.0-1.19.jar || true && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.19/flink-sql-connector-kafka-3.0.2-1.19.jar || true && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-table-api-java-bridge/1.19.1/flink-table-api-java-bridge-1.19.1.jar && \
    # wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar && \
    # wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.0-1.19/flink-connector-jdbc-3.1.0-1.19.jar && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-table-common/1.19.1/flink-table-common-1.19.1.jar && \
    wget -P /opt/flink/lib https://repo1.maven.org/maven2/org/apache/flink/flink-csv/1.19.1/flink-csv-1.19.1.jar && \
    #wget -P /opt/flink/lib/ https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-hive_2.12/1.19.1/flink-connector-hive_2.12-1.19.1.jar && \
    #wget -P /opt/flink/lib/ \
    #https://repo1.maven.org/maven2/org/apache/hive/hive-common/3.1.3/hive-common-3.1.3.jar \
    #https://repo1.maven.org/maven2/org/apache/hive/hive-exec/3.1.3/hive-exec-3.1.3.jar \
    #https://repo1.maven.org/maven2/org/apache/hive/hive-metastore/3.1.3/hive-metastore-3.1.3.jar \
    #https://repo1.maven.org/maven2/org/apache/hive/hive-serde/3.1.3/hive-serde-3.1.3.jar \
    #https://repo1.maven.org/maven2/org/apache/hive/hive-service-rpc/3.1.3/hive-service-rpc-3.1.3.jar \
    ##https://repo1.maven.org/maven2/org/apache/thrift/libfb303/0.9.3/libfb303-0.9.3.jar && \
    #wget -P /opt/flink/lib/ \
    #https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-common/3.3.6/hadoop-common-3.3.6.jar \
    #https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-common/3.3.6/hadoop-common-3.3.6.jar \
    #https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-client/3.3.6/hadoop-client-3.3.6.jar \
    #https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-hdfs/3.3.6/hadoop-hdfs-3.3.6.jar \
    #https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-mapreduce-client-core/3.3.6/hadoop-mapreduce-client-core-3.3.6.jar \
    #https://repo1.maven.org/maven2/org/apache/hadoop/thirdparty/hadoop-shaded-guava/1.1.1/hadoop-shaded-guava-1.1.1.jar  && \
    wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/com/fasterxml/woodstox/woodstox-core/6.6.1/woodstox-core-6.6.1.jar \
    https://repo1.maven.org/maven2/org/codehaus/woodstox/stax2-api/4.2.1/stax2-api-4.2.1.jar && \
    wget -P /opt/flink/lib/ \
    https://repo1.maven.org/maven2/org/apache/commons/commons-configuration2/2.10.1/commons-configuration2-2.10.1.jar \
    https://repo1.maven.org/maven2/commons-logging/commons-logging/1.2/commons-logging-1.2.jar && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-json/1.19.1/flink-json-1.19.1.jar || true && \
    wget -P /opt/flink/lib/ https://jdbc.postgresql.org/download/postgresql-42.7.5.jar || true && \
    # Filesystem catalog JAR for Flink 1.19
wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-table-filesystem-catalog/1.19.1/flink-table-filesystem-catalog-1.19.1.jar && \
    wget -P /opt/flink/lib/ https://repo1.maven.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.19.1/flink-sql-avro-confluent-registry-1.19.0.jar || true && \
    wget -P /opt/flink/lib/ https://github.com/knaufk/flink-faker/releases/download/v0.5.3/flink-faker-0.5.3.jar || true
RUN wget -P /opt/flink/lib/ \
 https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar

RUN javac -version && java -version
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH
# data 
#RUN apt-get update && apt-get install -y build-essential git wget unzip
#RUN cd /tmp && git clone https://github.com/antonis-papaioannou/linearRoad.git
#RUN cd /tmp/linearRoad/benchmark && mvn clean install
#
# Compile and copy the benchmark generator tool
# Generate a test input file for benchmarking
#RUN /opt/linear_road/xsdgen 1 | gzip > /opt/linear_road/input.gz
RUN mkdir -p /tmp/data
COPY ../data/flink_data/war_and_peace.txt /tmp/data/war_and_peace.txt
RUN cd /tmp/data && \
    awk 'BEGIN {FS="\n"; OFS=","} {print NR, length($0), $0}' war_and_peace.txt > war_and_peace.csv
RUN chmod 644 /tmp/data/war_and_peace.csv
RUN chmod 755 /tmp/data
RUN chown flink /tmp/data/*.csv
RUN chown flink /opt/flink/lib/*.jar

# Copy configuration
COPY flink/conf/* /opt/flink/conf/

# Copy the init SQL file
COPY flink/scripts/init.sql /opt/flink/init.sql

RUN mkdir -p /tmp/flink_catalog/warehouse
ENV FLINK_WAREHOUSE=file:///tmp/flink_catalog/warehouse

# Create CLI lib folder
#COPY flink/bin/* /opt/sql-client/
COPY flink/bin/* /opt/sql-client/bin/
RUN mkdir -p /opt/sql-client/bin
RUN mkdir -p /opt/sql-client/lib
WORKDIR /opt/sql-client

COPY flink/docker-entrypoint.sh /

RUN chmod +x /docker-entrypoint.sh

ENV SQL_CLIENT_HOME /opt/sql-client

ENTRYPOINT ["/docker-entrypoint.sh"]

