FROM ubuntu:noble

RUN apt-get update && \
    apt-get install -y openjdk-8-jdk wget && \
    apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

# Download the correct SQLLine JAR file
RUN wget https://repo1.maven.org/maven2/sqlline/sqlline/1.12.0/sqlline-1.12.0-jar-with-dependencies.jar -O /sqlline.jar

ENTRYPOINT ["java", "-jar", "/sqlline.jar"]

