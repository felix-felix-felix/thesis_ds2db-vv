# ---------------------
# Stage 1: Build Flink Stream App with Maven
# ---------------------
FROM maven:3.9.6-eclipse-temurin-21 AS builder

# Set workdir inside Maven image
WORKDIR /build

COPY client/client /build
RUN mkdir -p /build/config
COPY client/config/logback.xml /build/src/main/resources/logback.xml
# Copy only the flink-stream-app project
#COPY client/jars/flink-stream-app /build

# Package the JAR
RUN mvn clean package -DskipTests

# ---------------------
# Stage 2: Runtime Image
# ---------------------
FROM alpine:latest

RUN apk add --no-cache \
    curl \
    net-tools \
    jq \
    bash \
    docker-cli \
    openjdk21

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk \
    PATH=$PATH:/usr/lib/jvm/java-21-openjdk/bin 

# Create working directories
RUN mkdir -p /scripts /scripts/psql /scripts/flink /workspace

# Copy scripts from host
COPY client/scripts /scripts
COPY client/client/src/main/java/org/example/delegationEngine/testQueries/queries.sql /scripts/queries.sql 

# Make shell scripts executable
RUN chmod +x /scripts/*.sh

# Copy the built JAR from builder stage
COPY --from=builder /build/target/client-1.0-SNAPSHOT-shaded.jar /workspace/client.jar

COPY client/conn/ /workspace/conn/

# Set working directory
WORKDIR /workspace

#RUN grep -R --include="*.java" -n 'System\.getenv().getOrDefault' .


RUN printf '#!/bin/bash\nexec java -jar /workspace/client.jar "$@"\n' > /usr/local/bin/sql && \
    chmod +x /usr/local/bin/sql


ENTRYPOINT ["java", "-jar", "/workspace/client.jar"]

