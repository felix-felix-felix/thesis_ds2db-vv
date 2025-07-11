package org.example.stat;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.checkerframework.framework.qual.DefaultQualifier;
import org.example.connection.KafkaConsumer;
import org.example.util.Logger;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class KafkaStat {

    public final String source = "kafka";
    private final KafkaConsumer kafkaConsumer;
    private UniversalStat universalStat;
    private final Duration pollDuration;
    private final float pollRate;
    public boolean conceptDrift;
    private double driftThreshold = 0.1;

    public KafkaStat(UniversalStat universalStat, KafkaConsumer kafkaConsumer,Duration pollDuration, float pollRate) {
        this.universalStat = universalStat;
        this.kafkaConsumer = kafkaConsumer;
        this.pollDuration = pollDuration;
        this.pollRate = pollRate;
    }

    public void collectStats(String topic, List<Integer> keyPositions) {
        //System.out.println("Collecting stats, key positions: " + keyPositions);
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


        for (int pos : keyPositions) {
            List<Double> nums = numericValues.get(pos);
            Map<String, Integer> freqs = frequencyMap.get(pos);

            long rowCount = Math.max(nums.size(), freqs.values().stream().mapToInt(Integer::intValue).sum());
            Double avg = null;
            if (!nums.isEmpty()) {
                avg = nums.stream().mapToDouble(Double::doubleValue).average().orElse(0.0);
            }

            long distinctCount = freqs.keySet().size();
            String mostCommonVal = freqs.entrySet().stream()
                    .max(Map.Entry.comparingByValue())
                    .map(Map.Entry::getKey)
                    .orElse(null);

            long nullCount = rowCount - (nums.size() + freqs.values().stream().mapToInt(Integer::intValue).sum());
            double nullFraction = rowCount > 0 ? (double) nullCount / rowCount : 0.0;

            Map<String, Integer> valueDistribution = new HashMap<>(freqs);
            String column = "key[" + pos + "]";

            ColumnStats columnStats = new ColumnStats(
                    rowCount,
                    avg,
                    distinctCount,
                    mostCommonVal,
                    nullFraction,
                    valueDistribution
            );

            universalStat.putStat(source, topic, column, columnStats);
        }

    }

    public void monitorStream(List<String> topics, List<List<Integer> > keyPositionsList) {
        Map<Integer, Double> previousAverages = new HashMap<>();
        assert topics.size() == keyPositionsList.size();
        while (true) {
            try {
                for (int i = 0; i < topics.size(); i++) {
                collectStats(topics.get(i), keyPositionsList.get(i));
                conceptDrift = false;

                /*
                ToDo : adapt this to new stat obj
                for (Stat stat : stats) {
                    Logger.info(stat.toString());
                }
                for (Stat stat : stats) {
                    if (stat.getName().contains("_avg")) {
                        int keyPos = Integer.parseInt(stat.getName().split("\\[|\\]")[1]);
                        double currentAvg = ((Number) stat.getValue()).doubleValue();

                        if (previousAverages.containsKey(keyPos)) {
                            double previousAvg = previousAverages.get(keyPos);
                            double relativeChange = Math.abs(currentAvg - previousAvg) / (previousAvg == 0 ? 1 : previousAvg);
                            if (relativeChange > driftThreshold) {
                                conceptDrift = true;
                                Logger.warn(String.format(
                                        "Concept drift detected at key[%d]: previous=%.2f, current=%.2f",
                                        keyPos, previousAvg, currentAvg
                                ));
                            }
                        }

                        previousAverages.put(keyPos, currentAvg);
                    }
                }*/
                }

                long sleepMillis = (long) (pollRate * 1000);
                Thread.sleep(sleepMillis);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                Logger.error("Stream monitoring interrupted.");
                break;
            } catch (Exception ex) {
                Logger.error("Error while monitoring stream: " + ex.getMessage());
            }
        }
    }
}
