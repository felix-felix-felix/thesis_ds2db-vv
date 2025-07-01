package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.util.Properties;

public class KafkaFileProducer {

    public static void main(String[] args) throws Exception {
        String basePath = System.getenv().getOrDefault("KAFKA_DATA_PATH", "data/kafka_data/");

        Properties props = new Properties();
        props.put("bootstrap.servers", "kafka:29092");
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // Add book_id as integer (first element)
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
                    sendBook(producer, basePath, book[1], book[2], book[3], Integer.parseInt(book[0]));
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }).start();
        }

        Thread.sleep(10000); // keep main alive while threads run
        producer.close();
    }

    private static void sendBook(KafkaProducer<String, String> producer, String basePath, String fileName, String author, String title, int bookId) throws Exception {
        File file = new File(basePath + fileName);
        BufferedReader reader = new BufferedReader(new FileReader(file));

        String line;
        long lineNumber = 1;

        while ((line = reader.readLine()) != null) {
            // Include bookId in the message, CSV: bookId,author,title,lineNumber,line
            String value = String.format("%d,\"%s\",\"%s\",%d,\"%s\"", bookId, author, title, lineNumber++, line);
            producer.send(new ProducerRecord<>("book-stream-output-topic", null, value));
        }

        reader.close();
    }
}

