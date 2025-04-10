FROM sql-client:local AS sqlclient
FROM flink:1.19.0-scala_2.12-java11

COPY --from=sqlclient /opt/flink/lib/flink-connector-jdbc-*.jar /opt/flink/lib/ 
COPY --from=sqlclient /opt/flink/lib/postgresql*.jar /opt/flink/lib/ 
