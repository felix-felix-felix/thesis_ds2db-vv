FROM confluentinc/cp-kafka-connect:7.6.0

USER root

# Install necessary tools (curl, tar, gzip, java 17 JDK)
RUN microdnf install -y curl tar gzip java-17-openjdk && microdnf clean all

# Download and install confluent-hub client
RUN curl -L -o /tmp/confluent-hub-client.tar.gz https://client.hub.confluent.io/confluent-hub-client-latest.tar.gz && \
    mkdir -p /opt/confluent-hub-client && \
    tar -xzf /tmp/confluent-hub-client.tar.gz -C /opt/confluent-hub-client && \
    ln -s /opt/confluent-hub-client/bin/confluent-hub /usr/local/bin/confluent-hub && \
    chmod +x /usr/local/bin/confluent-hub

# Use confluent-hub to install JDBC connector
RUN /usr/local/bin/confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:latest

USER appuser

