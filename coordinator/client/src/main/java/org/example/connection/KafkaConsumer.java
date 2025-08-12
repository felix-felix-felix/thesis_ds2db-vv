package org.example.connection;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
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

    private org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer;
    private String ip_address = "localhost:9092";
    private String topic = "";

    public KafkaConsumer(String ip_address, String topic) {
        this.ip_address = ip_address;
        this.topic = topic;
    }

    public KafkaConsumer() {
    }

    @Override
    public void connect() {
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


    public Stream<List<String>> streamRecords(Duration pollDuration, List<Integer> positions) {
        if (consumer == null) {
            throw new IllegalStateException("Consumer not connected. Call connect() first.");
        }

        ConsumerRecords<String, String> records = consumer.poll(pollDuration);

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

}
