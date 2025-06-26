# ---------------------
# Stage 1: Build Flink Stream App with Maven
# ---------------------
FROM maven:3.9.6-eclipse-temurin-17 AS builder

# Set workdir inside Maven image
WORKDIR /build

# Copy only the flink-stream-app project
COPY coordinator/jars/flink-stream-app /build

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
    openjdk11

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk \
    PATH=$PATH:/usr/lib/jvm/java-11-openjdk/bin

# Create working directories
RUN mkdir -p /scripts /scripts/psql /scripts/flink /workspace

# Copy scripts from host
COPY coordinator/scripts /scripts

# Make shell scripts executable
RUN chmod +x /scripts/*.sh

# Copy the built JAR from builder stage
COPY --from=builder /build/target/flink-stream-app-1.0-SNAPSHOT.jar /workspace/
COPY coordinator/conn/ /workspace/conn/

# Set working directory
WORKDIR /workspace

# Idle command for container debugging / testing
CMD ["sleep", "infinity"]

