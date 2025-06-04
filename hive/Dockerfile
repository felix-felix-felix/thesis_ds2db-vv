FROM apache/hive:3.1.3

USER root

RUN apt-get update && \
    apt-get install -y wget net-tools netcat 

RUN wget -P /opt/hive/lib/ \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar

RUN mkdir -p /tmp/hive/warehouse && \
    chmod -R 777 /tmp/hive

USER hive 
COPY hive/scripts/start-hive.sh /opt/hive/start-hive.sh

ENTRYPOINT ["/opt/hive/start-hive.sh"]
