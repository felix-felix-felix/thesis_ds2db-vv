package org.example.connection;

import org.example.conf.Config;
import org.example.connection.Executors.*;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.function.Supplier;
import java.util.stream.Stream;

public class Executor {
    private final Config config = new Config();
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Executor.class);
    private final Map<String,KafkaConsumer> kafkaConsumers = new HashMap<>();
    private final KsqlDBQueryExecutor kafkaQueryExecutor;
    private final PostgresQueryExecutor postgresQueryExecutor;


    private final ExecutorService asyncPool = Executors.newFixedThreadPool(
            Math.max(8, Runtime.getRuntime().availableProcessors())
    );

    public Executor() {
        kafkaQueryExecutor = new KsqlDBQueryExecutor();
        postgresQueryExecutor = new PostgresQueryExecutor();
    }
    public KsqlDBQueryExecutor getKsqlDBQueryExecutor() {
        return kafkaQueryExecutor;
    }
    public QueryExecutor getExecutor(String system) {
        if (system.equals("postgres") || system.equals("postgresql")) {
            return postgresQueryExecutor;
        }
        if (system.equals("kafka")) {
            return kafkaQueryExecutor;
        }
        return null;
    }
    public PostgresQueryExecutor getPostgresQueryExecutor() {
        return postgresQueryExecutor;
    }
    public KafkaConsumer getKafkaConsumer(String topic) {
        return kafkaConsumers.computeIfAbsent(topic, k -> new KafkaConsumer(topic));
    }
    public void setKafkaConsumers(String topic) {
        if (kafkaConsumers.containsKey(topic)) {
            return;
        }
        KafkaConsumer kafkaConsumer = getKafkaConsumer(topic);
        kafkaConsumers.put(topic, kafkaConsumer);
    }

    public Object execute(String system, String sql, Float timeout) {
        if (system == null || system.isEmpty()) {
            throw new IllegalArgumentException("system is null or empty");
        }
        if (sql == null || sql.isEmpty()) {
            throw new IllegalArgumentException("sql is null or empty");
        }
        log.info(String.format("Executing on %s SQL: %s", system, sql));
        if (system.equals("postgres") || system.equals("postgresql")) {
                return timeout == null ? postgresQueryExecutor.execute(sql) : postgresQueryExecutor.execute(sql, timeout);
        }
        if (system.equals("kafka") || system.equals("ksql")) {
                return timeout == null ? kafkaQueryExecutor.execute(sql) : kafkaQueryExecutor.execute(sql, timeout);

        }
        return null;
    }
    public Object execute(String system, String sql) {
        return execute(system, sql, null);
    }
    public void runScript(String system, String filePath, boolean closeAfterRun) {
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line);
                if (line.trim().endsWith(";")) {
                    String sql = sb.toString().trim();
                    sql = sql.substring(0, sql.length() - 1); // remove semicolon
                    System.out.println("Executing:\n" + sql);
                    execute(system, sql);
                    sb.setLength(0);
                } else {
                    sb.append(" ");
                }
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
    public CompletableFuture<Void> executeAsync(String system, String sql) {
        return CompletableFuture.runAsync(() -> execute(system, sql), asyncPool);
    }

    public CompletableFuture<Void> executeAsync(String system, String sql, Float timeout) {
        return CompletableFuture.runAsync(() -> execute(system, sql, timeout), asyncPool);
    }
    public CompletableFuture<Void> registerKafkaTopicAsync(String connectorName, String connectorJson) {
        return CompletableFuture.runAsync(() -> {
            try {
                kafkaQueryExecutor.registerKafkaConnector(connectorName, connectorJson);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        }, asyncPool);
    }
    public <T> CompletableFuture<T> supplyAsync(Supplier<T> supplier) {
        return CompletableFuture.supplyAsync(supplier, asyncPool);
    }
    public Stream<List<String>> consumeRecords(String system, String topic, Duration pollDuration, List<Integer> positions) {
        if (system == null || system.isEmpty()) {
            throw new IllegalArgumentException("system is null or empty");
        }
        if (positions == null || positions.isEmpty()) {
            throw new IllegalArgumentException("positions is null or empty");
        }
        if (pollDuration == null) {
            throw new IllegalArgumentException("pollDuration is null");
        }
        if (system.equals("kafka")) {
            return kafkaConsumers.computeIfAbsent(topic, k -> new KafkaConsumer(topic)).streamRecords(pollDuration, positions);
        }
        return null;
    }
    public void setKafkaTestConsumer(KafkaConsumer kafkaConsumer, String testTopic) {
        assert kafkaConsumer instanceof SimulateKafkaConsumer;
       kafkaConsumers.put(testTopic, kafkaConsumer);
    }
    public void connect() {
        kafkaQueryExecutor.connect();
        postgresQueryExecutor.connect();

    }
    public void close() {
        kafkaQueryExecutor.close();
        postgresQueryExecutor.close();
    }

    public java.util.concurrent.Executor getAsyncPool() {
        return asyncPool;
    }
}
