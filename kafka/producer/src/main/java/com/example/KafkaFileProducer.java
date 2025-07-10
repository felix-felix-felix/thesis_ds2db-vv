package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.util.Properties;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;


public class KafkaFileProducer {

    private static final AtomicLong globalSequenceNumber = new AtomicLong(0);
    private static final int LINE_DELAY_MS = Integer.parseInt(System.getenv().getOrDefault("LINE_DELAY_MS", "50"));


    public static void main(String[] args) throws Exception {
        String basePath = System.getenv().getOrDefault("KAFKA_DATA_PATH", "data/kafka_data/");

        Properties props = new Properties();
        props.put("bootstrap.servers", "kafka:29092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // Add book_id as integer (first element)
        long startTime = java.time.Instant.now().getEpochSecond();
        long duration = 15 * 60;
        while (java.time.Instant.now().getEpochSecond() - startTime < duration) {

            String[][] books = {
                {"1", "war_and_peace.txt", "Leo Tolstoy", "War and Peace"},
                {"2", "brothers_karamazov.txt", "Fyodor Dostoyevsky", "The Brothers Karamazov"},
                {"3", "the_idiot.txt", "Fyodor Dostoyevsky", "The Idiot"},
                {"4", "crime_and_punishment.txt", "Fyodor Dostoyevsky", "Crime and Punishment"},
                {"5", "ulysses.txt", "James Joyce", "Ulysses"},
                {"6", "moby_dick.txt", "Herman Melville", "Moby Dick"},
                {"7", "the_history_of_the_peloponnesian_war.txt", "Thucydides", "The History of the Peloponnesian War"},
                {"8", "the_history_of_herodotus—volume_1.txt", "Herodotus", "The History of Herodotus — Volume 1"},
                {"9", "los_cuatro_jinetes_del_apocalipsis.txt", "Vicente Blasco Ibáñez", "Los Cuatro Jinetes del Apocalipsis"}
            };
            for (String[] book : books) {
                new Thread(() -> {
                    try {
                        // Sleep randomly between 10ms and 100ms
                        Thread.sleep(10 + (int)(Math.random() * 90));
                        sendBook(producer, basePath, book[1], book[2], book[3], Integer.parseInt(book[0]));
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }).start();
            }
            Thread.sleep(10000); // keep main alive while threads run
            if (true && false)
                    break;
        }
        producer.close();
    }

    private static void sendBook(KafkaProducer<String, String> producer, String basePath, String fileName, String author, String title, int bookId) throws Exception {
        File file = new File(basePath + fileName);
        BufferedReader reader = new BufferedReader(new FileReader(file));

        String line;
        long lineNumber = 1;

        while ((line = reader.readLine()) != null) {
            long sequenceNumber = globalSequenceNumber.getAndIncrement();

            // Include bookId in the message, CSV: bookId,author,title,lineNumber,line
            String timestamp = java.time.Instant.now().toString();
            // include tuple id as global count
            String value = String.format("%d,%d,\"%s\",\"%s\",%d,\"%s\",\"%s\"",
                    sequenceNumber, bookId, author, title, lineNumber++, line.replace("\"", "\"\""), timestamp);

            producer.send(new ProducerRecord<>("book-stream-output-topic", null, value));

            Thread.sleep(LINE_DELAY_MS);
        }

        reader.close();
    }
}

