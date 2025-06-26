# producer.Dockerfile
FROM maven:3.8.5-openjdk-17 AS builder
WORKDIR /app
COPY kafka/producer/pom.xml .
COPY kafka/producer/src ./src
RUN mvn clean package

FROM openjdk:17
WORKDIR /app
COPY --from=builder /app/target/kafka-producer-1.0.jar app.jar
COPY data/kafka_data /app/data/kafka_data
CMD ["java", "-jar", "app.jar"]

