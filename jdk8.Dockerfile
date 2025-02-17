FROM ubuntu:noble

RUN apt-get update && \
    apt-get install -y openjdk-8-jdk && \
    apt-get clean

ENV JAVA_HOME=/usr/lib/jvm/java-8-openjdk-amd64
ENV PATH=$JAVA_HOME/bin:$PATH

CMD ["java", "-version"]

