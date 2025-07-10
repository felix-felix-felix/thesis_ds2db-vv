# producer.Dockerfile

# first exampe
FROM maven:3.8.5-openjdk-17 AS builder
WORKDIR /app
COPY kafka/producer/pom.xml .
COPY kafka/producer/src ./src
RUN mvn clean package
# linearroad 
WORKDIR /linearroad
RUN git clone https://github.com/twiechert/kafka-streams-linearroad.git .
RUN sed -i '/<\/dependencies>/i\
        <dependency>\n\
            <groupId>javax.annotation</groupId>\n\
            <artifactId>javax.annotation-api</artifactId>\n\
            <version>1.3.2</version>\n\
        </dependency>' pom.xml
RUN mvn clean package
RUN ls -lh /linearroad/target

FROM openjdk:17
WORKDIR /app
COPY --from=builder /app/target/kafka-producer-1.0.jar app.jar
COPY --from=builder /linearroad/target/kafka-linearroad-1.0-SNAPSHOT.jar /app/linearroad.jar


COPY data/kafka_data /app/data/kafka_data
CMD ["java", "-jar", "linearroad.jar"]
