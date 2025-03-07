FROM openjdk:8-jdk-slim

RUN apt-get update && \
    apt-get install -y wget && \
    apt-get clean

# Download SQLLine
RUN wget https://repo1.maven.org/maven2/sqlline/sqlline/1.12.0/sqlline-1.12.0-jar-with-dependencies.jar -O /sqlline.jar

# Download Flink SQL JDBC driver bundle
RUN wget https://repo1.maven.org/maven2/org/apache/flink/flink-sql-jdbc-driver-bundle/1.19.0/flink-sql-jdbc-driver-bundle-1.19.0.jar -O /flink-sql-jdbc-driver-bundle.jar

# Download SLF4J API and Simple Logger
RUN wget https://repo1.maven.org/maven2/org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar -O /slf4j-api.jar
RUN wget https://repo1.maven.org/maven2/org/slf4j/slf4j-simple/1.7.36/slf4j-simple-1.7.36.jar -O /slf4j-simple.jar

# Set the classpath to include all JAR files
ENV CLASSPATH=/sqlline.jar:/flink-sql-jdbc-driver-bundle.jar:/slf4j-api.jar:/slf4j-simple.jar

# Keep the container running
CMD ["tail", "-f", "/dev/null"]

#ENTRYPOINT ["rlwrap", "java", "-jar", "/sqlline.jar"]
