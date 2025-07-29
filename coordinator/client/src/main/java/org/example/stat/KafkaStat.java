package org.example.stat;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.checkerframework.framework.qual.DefaultQualifier;
import org.example.connection.KafkaConsumer;
import org.example.util.Logger;
import org.example.util.Pair;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class KafkaStat {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(KafkaStat.class);
    public final String source = "kafka";
    private final String topic;
    private final List<Integer> positions = Collections.synchronizedList(new ArrayList<>());
    private final KafkaConsumer kafkaConsumer;
    private UniversalStat universalStat;
    private final Duration pollDuration;
    public boolean conceptDrift;
    private double driftThreshold = 0.1;
    private float pollRate;
    private final float minPollRate = 0.1f;
    private final float maxPollRate = 10.0f;
    private final float adjustmentFactor = 0.9f;


    public KafkaStat(UniversalStat universalStat, KafkaConsumer kafkaConsumer,Duration pollDuration, float pollRate, String topic) {
        this(universalStat, kafkaConsumer, pollDuration, pollRate, topic, new ArrayList<>());
    }
    public KafkaStat(UniversalStat universalStat, KafkaConsumer kafkaConsumer,Duration pollDuration, float pollRate, String topic, List<Integer> keyPositions) {
        log.trace("Creating KafkaStat for {} monitoring keys {}", topic, keyPositions);
        this.universalStat = universalStat;
        this.kafkaConsumer = kafkaConsumer;
        this.pollDuration = pollDuration;
        this.pollRate = pollRate;
        this.topic = topic;
        this.positions.addAll(keyPositions);
        startMonitoring();
    }
    public void monitorCol(String topic, int pos) {
        if (!topic.equals(this.topic)) {
            log.error("Topic {} does not match topic {}", topic, this.topic);
            return;
        }
        if (this.positions.contains(pos)) {
            log.error("Position {} already exists", pos);
            return;
        }
        log.trace("Monitoring position {}", pos);
        this.positions.add(pos);
        this.pollRate = this.minPollRate;
    }

    private void startMonitoring() {
        new Thread(this::monitorStream, "KafkaStat-Monitor-" + topic).start();
    }

    private void collectStats() {
        log.info("Collecting stats for {} positions {}", this.topic, this.positions);
        //System.out.println("Collecting stats, key positions: " + keyPositions);
        Stream<List<String>> records = kafkaConsumer.streamRecords(pollDuration, positions);

        Map<Integer, List<Double>> numericValues = new HashMap<>();
        Map<Integer, Map<String, Integer>> frequencyMap = new HashMap<>();

        for (int pos : positions) {
            numericValues.put(pos, new ArrayList<>());
            frequencyMap.put(pos, new HashMap<>());
        }

        records.forEach(row -> {
            for (int i = 0; i < positions.size(); i++) {
                int pos = positions.get(i);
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


        for (int pos : positions) {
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

            log.info("Collecting stats for {}{}{} column {}", source, topic, column, columnStats);
            universalStat.putStat(source, topic, column, columnStats);
        }
    }

    private void monitorStream() {
        Map<String, Double> previousAverages = new HashMap<>();
        while (true) {
            try {
                    collectStats();
                    conceptDrift = false;

                    List<Pair<String,ColumnStats>> stats = universalStat.getSourceStat("kafka");
                    for (Pair<String, ColumnStats> statsPair : stats) {
                        String name = statsPair.getFirst();
                        ColumnStats stat = statsPair.getSecond();
                        log.info(stat.toString());
                        if (stat.avg != null) {
                            double currentAvg = stat.getAvg();

                            if (previousAverages.containsKey(name)) {
                                double previousAvg = previousAverages.get(name);
                                double relativeChange = Math.abs(currentAvg - previousAvg) / (previousAvg == 0 ? 1 : previousAvg);
                                if (relativeChange > driftThreshold) {
                                    conceptDrift = true;
                                    log.warn(String.format(
                                            "Concept drift detected at %s: previous=%.2f, current=%.2f",
                                            name, previousAvg, currentAvg
                                    ));
                                }
                            }

                            previousAverages.put(name, currentAvg);
                        }
                    }


                if (conceptDrift) {
                    pollRate = Math.max(minPollRate, pollRate * adjustmentFactor);
                    log.warn(String.format("Increasing poll frequency (pollRate=%.2f s)", pollRate));
                } else {
                    pollRate = Math.min(maxPollRate, pollRate / adjustmentFactor);
                    log.info(String.format("Decreasing poll frequency (pollRate=%.2f s)", pollRate));
                }

                long sleepMillis = (long) (pollRate * 1000);
                Thread.sleep(sleepMillis);


            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("Stream monitoring interrupted.");
                break;
            } catch (Exception ex) {
                log.error("Error while monitoring stream: " + ex.getMessage());
            }
        }
    }
}
