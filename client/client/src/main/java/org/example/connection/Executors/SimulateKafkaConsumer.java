package org.example.connection.Executors;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;

public class SimulateKafkaConsumer extends KafkaConsumer {

    private final List<List<String>> testData;

    public SimulateKafkaConsumer(List<List<String>> testData) {
        this.testData = testData;
    }

    @Override
    public Stream<List<String>> streamRecords(Duration pollDuration, List<Integer> positions) {
        return testData.stream()
                .map(row -> {
                    return positions.stream()
                            .map(pos -> pos < row.size() ? row.get(pos) : null)
                            .toList();
                });
    }

    @Override
    public void connect() {
    }

    @Override
    public void close() {
    }
}
