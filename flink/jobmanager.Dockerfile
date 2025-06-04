FROM sql-client:local AS sqlclient
FROM flink:1.19.1-scala_2.12-java11

#COPY --from=sqlclient /opt/flink/lib/*.jar /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/flink-connector-jdbc-*.jar /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/postgresql*.jar /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/woodstox-core-*.jar /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/stax2-api-*.jar /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/commons-logging-*.jar  /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/flink-sql-connector-kafka-*.jar /opt/flink/lib/
COPY --from=sqlclient /opt/flink/lib/flink-table-api-java-bridge-*.jar /opt/flink/lib/
COPY --from=sqlclient /opt/flink/lib/flink-table-common-*.jar /opt/flink/lib/
COPY --from=sqlclient /opt/flink/lib/flink-csv*.jar /opt/flink/lib/
#COPY --from=sqlclient /opt/flink/lib/hadoop-common-*.jar  /opt/flink/lib/ 
#COPY --from=sqlclient /opt/flink/lib/hadoop-client-*.jar  /opt/flink/lib/ 
#COPY --from=sqlclient /opt/flink/lib/hadoop-hdfs-*.jar  /opt/flink/lib/ 
#COPY --from=sqlclient /opt/flink/lib/hadoop-shaded-guava-*.jar /opt/flink/lib/ 
#
