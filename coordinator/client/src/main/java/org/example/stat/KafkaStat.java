package org.example.stat;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.connection.KafkaConsumer;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class KafkaStat {

    private final KafkaConsumer kafkaConsumer;
    private final Duration pollDuration;
    private final List<Integer> keyPositions;

    public KafkaStat(KafkaConsumer kafkaConsumer, List<Integer> keyPositions, Duration pollDuration) {
        this.kafkaConsumer = kafkaConsumer;
        this.pollDuration = pollDuration;
        this.keyPositions = keyPositions;
    }

    public List<Stat> collectStats() {
        System.out.println("Collecting stats, key positions: " + keyPositions);
        Stream<List<String>> records = kafkaConsumer.streamRecords(pollDuration, keyPositions);

        Map<Integer, List<Double>> numericValues = new HashMap<>();
        Map<Integer, Map<String, Integer>> frequencyMap = new HashMap<>();

        for (int pos : keyPositions) {
            numericValues.put(pos, new ArrayList<>());
            frequencyMap.put(pos, new HashMap<>());
        }

        records.forEach(row -> {
            for (int i = 0; i < keyPositions.size(); i++) {
                int pos = keyPositions.get(i);
                if (pos < row.size()) {
                    String val = row.get(i);

                    try {
                        double num = Double.parseDouble(val);
                        numericValues.get(pos).add(num);
                    } catch (NumberFormatException e) {
                        Map<String, Integer> freq = frequencyMap.get(pos);
                        freq.put(val, freq.getOrDefault(val, 0) + 1);
                    }
                }
            }
        });

        List<Stat> stats = new ArrayList<>();

        for (int pos : keyPositions) {
            List<Double> nums = numericValues.get(pos);
            Map<String, Integer> freqs = frequencyMap.get(pos);

            if (!nums.isEmpty()) {
                double avg = nums.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
                double std = Math.sqrt(nums.stream().mapToDouble(d -> Math.pow(d - avg, 2)).average().orElse(0.0));

                stats.add(new UniversalStat("key[" + pos + "]_avg", Math.round(avg), "value", "Moving average"));
                stats.add(new UniversalStat("key[" + pos + "]_stddev", Math.round(std), "value", "Standard deviation"));
            }

            if (!freqs.isEmpty()) {
                stats.add(new UniversalStat("key[" + pos + "]_unique", freqs.size(), "keys", "Unique key count"));
                freqs.forEach((key, count) -> {
                    stats.add(new UniversalStat("key[" + pos + "]_freq_" + key, count, "count", "Frequency of value '" + key + "'"));
                });
            }
        }

        return stats;
    }
}
