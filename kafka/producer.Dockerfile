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
#FROM openjdk:8-jdk

WORKDIR /app
COPY --from=builder /app/target/kafka-file-producer.jar app.jar
COPY --from=builder /app/target/kafka-artificial-producer.jar app2.jar
COPY --from=builder /app/target/kafka-tpch.jar app3.jar
COPY --from=builder /linearroad/target/kafka-linearroad-1.0-SNAPSHOT.jar linearroad.jar



CMD ["java", "-jar", "app.jar"]
#CMD ["java", "-jar", "app2.jar"]
#CMD ["java", "-jar", "app3.jar"]
#CMD ["java", "-XX:+IgnoreUnrecognizedVMOptions", "-XX:-UseContainerSupport", \
  #"--add-opens", "java.base/java.lang=ALL-UNNAMED", \
  #"--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED", \
  #"--add-opens", "java.base/java.lang.reflect=ALL-UNNAMED","-jar", "/app/linearroad.jar", \
  #"--linearroad.data.path=/app/data/kafka_data/datadriverTestData/datafile3hours.dat", \
  #"--linearroad.kafka.bootstrapservers=kafka:29092", \
  #"--spring.profiles.active=cluster"]
