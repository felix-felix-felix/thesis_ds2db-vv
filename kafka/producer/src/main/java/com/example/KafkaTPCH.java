package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

public class KafkaTPCH {

    private static final AtomicLong globalSequenceNumber = new AtomicLong(0);
    private static final int LINE_DELAY_MS = Integer.parseInt(System.getenv().getOrDefault("LINE_DELAY_MS", "50"));
    private static final String TOPIC = System.getenv().getOrDefault("KAFKA_TOPIC", "orders_topic");

    public static void main(String[] args) throws Exception {
        String basePath = System.getenv().getOrDefault("KAFKA_DATA_PATH", "/tmp/data/");
        String filePath = Paths.get(basePath, "orders.tbl").toString();

        Properties props = new Properties();
        props.put("bootstrap.servers", "kafka:29092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props);
             BufferedReader br = new BufferedReader(new FileReader(filePath))) {

            String line;
            while ((line = br.readLine()) != null) {
                if (line.endsWith("|")) {
                    line = line.substring(0, line.length() - 1);
                }

                String[] fields = line.split("\\|");

                if (fields.length < 9) {
                    System.err.println("Skipping malformed line: " + line);
                    continue;
                }

                String key = fields[0]; // O_ORDERKEY as key

                String value = String.format(
                        "%s,%s,\"%s\",%s,\"%s\",\"%s\",\"%s\",%s,\"%s\",%s",
                        fields[0],                  // O_ORDERKEY
                        fields[1],                  // O_CUSTKEY
                        fields[2],                  // O_ORDERSTATUS
                        fields[3],                  // O_TOTALPRICE
                        fields[4],                  // O_ORDERDATE
                        fields[5],                  // O_ORDERPRIORITY
                        fields[6],                  // O_CLERK
                        fields[7],                  // O_SHIPPRIORITY
                        fields[8].replace(",", " "),// O_COMMENT (remove/replace commas)
                        System.currentTimeMillis()  // TIMESTAMP
                );

                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, key, value);
                producer.send(record);

                long seq = globalSequenceNumber.incrementAndGet();
                if (seq % 1000 == 0) {
                    System.out.printf("Produced %d records%n", seq);
                }

                Thread.sleep(LINE_DELAY_MS);
            }
        }

        System.out.println("Finished producing ORDERS data.");
    }
}
