package org.example.conf;

public class Config {

    private final PostgresConfig postgres;
    private final KafkaConfig kafka;
    private final KsqlDbConfig ksql;
    private final KafkaConnectConfig kafkaConnect;
    private final KafkaSchemaRegistryConfig kafkaSchemaRegistry;
    private final JdbcConfig jdbc;
    private final KafkaFdwConfig kafkaFdw;
    private final SnifferConfig sniffer;

    public Config() {
        this.postgres = new PostgresConfig();
        this.ksql = new KsqlDbConfig();
        this.kafka = new KafkaConfig();
        this.kafkaConnect = new KafkaConnectConfig();
        this.kafkaSchemaRegistry = new KafkaSchemaRegistryConfig();
        this.jdbc = new JdbcConfig();
        this.kafkaFdw = new KafkaFdwConfig();
        this.sniffer = new SnifferConfig();
    }

    public PostgresConfig getPostgres() { return postgres; }
    public KsqlDbConfig getKsql() { return ksql; }
    public KafkaConfig getKafka() { return kafka; }
    public KafkaConnectConfig getKafkaConnect() { return kafkaConnect; }
    public KafkaSchemaRegistryConfig getKafkaSchemaRegistry() { return kafkaSchemaRegistry; }
    public JdbcConfig getJdbc() { return jdbc; }
    public KafkaFdwConfig getKafkaFdw() { return kafkaFdw; }
    public SnifferConfig getSniffer() { return sniffer; }

    public static class PostgresConfig {
        private final String connectorName;
        private final String host;
        private final String port;
        private final String db;
        private final String user;
        private final String password;

        private PostgresConfig() {
            this.connectorName = System.getenv().getOrDefault("CONNECTOR_NAME", "jdbc_postgres_source");
            this.host = System.getenv().getOrDefault("POSTGRES_HOST", "localhost");
            this.port = System.getenv().getOrDefault("POSTGRES_PORT", "5432");
            this.db = System.getenv().getOrDefault("POSTGRES_DB", "pgdb");
            this.user = System.getenv().getOrDefault("POSTGRES_USER", "postgres");
            this.password = System.getenv().getOrDefault("POSTGRES_PASSWORD", "postgres");
        }

        public String getConnectorName() { return connectorName; }
        public String getHost() { return host; }
        public String getPort() { return port; }
        public String getDb() { return db; }
        public String getUser() { return user; }
        public String getPassword() { return password; }
    }

    public static class KafkaConfig {
        private final String host;
        private final String port;
        private final String topic;

        private KafkaConfig() {
            this.host = System.getenv().getOrDefault("KAFKA_HOST", "localhost");
            this.port = System.getenv().getOrDefault("KAFKA_PORT", "9092");
            this.topic = System.getenv().getOrDefault("KAFKA_TOPIC", "book");
        }

        public String getHost() { return host; }
        public String getPort() { return port; }
        public String getTopic() { return topic; }
    }

    public static class KsqlDbConfig {
        private final String host;
        private final Integer port;
        private final String topic;
        private final String format;
        private final Integer partition;
        private final String offset;

        private KsqlDbConfig() {
            this.host = System.getenv().getOrDefault("KSQL_HOST", "localhost");
            this.port = Integer.parseInt(System.getenv().getOrDefault("KSQL_PORT", "8088"));
            this.topic = System.getenv().getOrDefault("KSQL_TOPIC", "events");
            this.format = System.getenv().getOrDefault("KSQL_FORMAT", "json");
            this.partition = Integer.parseInt(System.getenv().getOrDefault("KSQL_PARTITION", "1"));
            this.offset = System.getenv().getOrDefault("KSQL_OFFSET", "latest");
        }

        public String getHost() { return host; }
        public Integer getPort() { return port; }
        public String getTopic() { return topic; }
        public String getFormat() { return format; }
        public Integer getPartition() { return partition; }
        public String getOffset() { return offset; }
    }

    public static class KafkaConnectConfig {
        private final String host;
        private final Integer port;

        private KafkaConnectConfig() {
            this.host = System.getenv().getOrDefault("KAFKA_CONNECT_HOST", "localhost");
            this.port = Integer.parseInt(System.getenv().getOrDefault("KAFKA_CONNECT_PORT", "8083"));
        }

        public String getHost() { return host; }
        public Integer getPort() { return port; }
    }

    public static class KafkaSchemaRegistryConfig {
        private final String host;
        private final Integer port;

        private KafkaSchemaRegistryConfig() {
            this.host = System.getenv().getOrDefault("KAFKA_SCHEMA_REG_HOST", "localhost");
            this.port = Integer.parseInt(System.getenv().getOrDefault("KAFKA_SCHEMA_REG_PORT", "8081"));
        }

        public String getHost() { return host; }
        public Integer getPort() { return port; }
    }

    public static class JdbcConfig {
        private final String connectionMode;
        private final String topicPrefix;
        private final Integer pollInterval;

        private JdbcConfig() {
            this.connectionMode = System.getenv().getOrDefault("JDBC_CONNECT_MODE", "bulk");
            this.topicPrefix = System.getenv().getOrDefault("JDBC_TOPIC_PREFIX", "jdbc-");
            this.pollInterval = Integer.parseInt(System.getenv().getOrDefault("JDBC_POLL_INTERVAL_MS", "5000"));
        }

        public String getConnectionMode() { return connectionMode; }
        public String getTopicPrefix() { return topicPrefix; }
        public Integer getPollInterval() { return pollInterval; }
    }

    public static class KafkaFdwConfig {
        private final String format;
        private final String topicPrefix;
        private final Integer batchSize;
        private final Integer bufferDelay;

        private KafkaFdwConfig() {
            this.format = System.getenv().getOrDefault("KAFKA_FDW_FORMAT", "csv");
            this.topicPrefix = System.getenv().getOrDefault("KAFKA_FDW_TOPIC_PREFIX", "stream");
            this.batchSize = Integer.parseInt(System.getenv().getOrDefault("KAFKA_FDW_BATCH_SIZE", "100"));
            this.bufferDelay = Integer.parseInt(System.getenv().getOrDefault("KAFKA_FDW_BUFFER_DELAY", "10"));
        }

        public String getFormat() { return format; }
        public String getTopicPrefix() { return topicPrefix; }
        public Integer getBatchSize() { return batchSize; }
        public Integer getBufferDelay() { return bufferDelay; }
    }

    public static class SnifferConfig {
        private final String host;
        private final Integer port;

        private SnifferConfig() {
            this.host = System.getenv().getOrDefault("SNIFFER_HOST", "localhost");
            this.port = Integer.parseInt(System.getenv().getOrDefault("SNIFFER_PORT", "5000"));
        }

        public String getHost() { return host; }
        public Integer getPort() { return port; }
    }
}
