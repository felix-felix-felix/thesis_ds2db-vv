package org.example.connection;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.sql.Connection;
import java.time.Duration;
import java.util.*;

public class KafkaQueryExecutor implements QueryExecutor {

    private KafkaConsumer<String, String> consumer;

    @Override
    public void connect() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka-broker:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "query-executor-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("output-topic")); // Topic from stream output
    }

    @Override
    public Object execute(String sqlLikeText) {
        // Just a keyword param for simulation, e.g., a word to filter
        String query = sqlLikeText.toLowerCase();

        Map<String, Long> result = new HashMap<>();
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));

        for (ConsumerRecord<String, String> record : records) {
            String key = record.key();
            String value = record.value();

            if (key != null && key.toLowerCase().contains(query)) {
                result.put(key, Long.parseLong(value));
            }
        }

        return result;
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
