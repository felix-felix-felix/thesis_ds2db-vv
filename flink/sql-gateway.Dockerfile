FROM flink:1.19.0-scala_2.12-java11

# Optional: Copy custom config if needed
COPY ./flink/conf /opt/flink/conf

WORKDIR /opt/flink

CMD ["bin/sql-gateway.sh", "start-foreground"]

