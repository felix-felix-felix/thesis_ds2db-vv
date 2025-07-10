package org.example.stat;

import org.example.connection.KafkaConsumer;
import org.example.connection.SimulateKafkaConsumer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.*;

public class KafkaStatTest {

    @Test
    public void testKafkaStatWithSampleData() {
        List<List<String>> testData = List.of(
                List.of("10", "A", "100"),
                List.of("20", "B", "200"),
                List.of("30", "A", "300"),
                List.of("40", "B", "400")
        );

        KafkaConsumer testConsumer = new SimulateKafkaConsumer(testData);
        KafkaStat statCollector = new KafkaStat(testConsumer, List.of(0, 1, 2), Duration.ofMillis(100));

        List<Stat> stats = statCollector.collectStats();

        assertTrue(stats.stream().anyMatch(s -> s.getName().contains("key[0]_avg")));
        assertTrue(stats.stream().anyMatch(s -> s.getName().contains("key[1]_freq_A")));
        assertTrue(stats.stream().anyMatch(s -> s.getName().contains("key[2]_stddev")));
    }

    @Test
    public void testKafkaStatWithALotOfSampleData() {

    }
}
