FROM alpine:latest

RUN apk add --no-cache \
  curl \
  jq \
  bash \
  openjdk11

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk \
    PATH=$PATH:/usr/lib/jvm/java-11-openjdk/bin

RUN mkdir -p /scripts /scripts/psql /scripts/flink /workspace

# Copy coordinator scripts
COPY coordinator/scripts /scripts

RUN chmod +x /scripts/*.sh

WORKDIR /workspace

CMD ["sleep", "infinity"]

