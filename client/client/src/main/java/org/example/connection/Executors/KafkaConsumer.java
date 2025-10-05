package org.example.connection.Executors;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.conf.Config;
import org.example.util.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.time.Duration;
import java.util.*;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public class KafkaConsumer implements QueryExecutor {
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumer.class);
    private static final Config config = new Config();
    private org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer;
    private final String ip_address;
    private final String topic;
    private boolean connected = false;


    public KafkaConsumer(String topic) {
        String host = config.getKafka().getHost();
        String port = config.getKafka().getPort();
        this.ip_address = host + ":" + port;
        this.topic = topic;
    }
    public KafkaConsumer() {
        String host = config.getKafka().getHost();
        String port = config.getKafka().getPort();
        this.ip_address = host + ":" + port;
        this.topic = config.getKafka().getTopic();
    }

    @Override
    public void connect() {
        log.info(
                "Connecting to Kafka topic " + topic
        );
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ip_address);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "query-executor-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
                        }

    @Override
    public Object execute(String sqlLikeText) {
        if (!connected) {
            connect();
        }
       System.out.println("cant execut queries try ksqldb query executor: " + sqlLikeText);
       Object result = null;
       return result;
    }

    @Override
    public Object execute(String sql, Float timeout) throws Exception {
        return execute(sql);
    }

    @Override
    public List<String> getKeys(String table) {
        return List.of();
    }

    @Override
    public List<Pair<String, String>> getDatatypes(String table, List<String> variables) {
        return List.of();
    }

    @Override
    public boolean tableExists(String table) {
        return false;
    }

    @Override
    public int tableCount(String table) {
        return 0;
    }

    public int getNParts() {
        if (consumer == null) {
            throw new IllegalStateException("Consumer not connected. Call connect() first.");
        }

        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));

        if (records.isEmpty()) {
            throw new IllegalStateException("No records available to determine number of parts.");
        }

        ConsumerRecord<String, String> record = records.iterator().next();
        String[] parts = record.value().split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);

        return parts.length;
    }


    public Stream<List<String>> streamRecords(Duration pollDuration) {
        if (consumer == null) {
            throw new IllegalStateException("Consumer not connected. Call connect() first.");
        }


        ConsumerRecords<String, String> records;
        do{
            records = consumer.poll(pollDuration); }
        while (records.isEmpty());
        return StreamSupport.stream(records.spliterator(), false)
                .map(record -> {
                    String[] parts = record.value().split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
                    return Arrays.stream(parts).toList();
                });
    }

    public Stream<List<String>> streamRecords(Duration pollDuration, List<Integer> positions) {
        if (consumer == null) {
            throw new IllegalStateException("Consumer not connected. Call connect() first.");
        }

        ConsumerRecords<String, String> records;
        do{
            records = consumer.poll(pollDuration); }
        while (records.isEmpty());

        return StreamSupport.stream(records.spliterator(), false)
                .map(record -> {
                    String[] parts = record.value().split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
                    List<String> extracted = new ArrayList<>();
                    for (int index : positions) {
                        extracted.add(index < parts.length ? parts[index] : null);
                    }
                    return extracted;
                });
    }


    @Override
    public void close() {
        if (consumer != null) {
            consumer.close();
        }
    }

    public Connection getConnection() {
        return null;
    }

    public static void main(String[] args) {
        KafkaConsumer kafkaConsumer = new KafkaConsumer("orders_topic");
        kafkaConsumer.connect();
        kafkaConsumer.streamRecords(Duration.ofMillis(100)).forEach(System.out::println);
    }
}
