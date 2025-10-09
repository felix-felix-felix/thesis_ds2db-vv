package org.example.stat.collectors;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;
import org.example.connection.Executors.KafkaConsumer;
import org.example.sql.Condition;
import org.example.sql.Conditions;
import org.example.sql.Subquery;
import org.example.sql.Variable;
import org.example.util.Pair;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public class KafkaStat {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(KafkaStat.class);
    public static final String source = "kafka";
    private String topic;
    private final Map<String, KafkaTopicStat> monitored = new HashMap<>();
    private final UniversalStat universalStat;
    private final Executor executor;
    private final StreamTopicTable streamTopicTable = StreamTopicTable.getInstance();

    public KafkaStat(UniversalStat universalStat, Executor executor) {
        this.universalStat = universalStat;
        this.executor = executor;
    }
    public boolean isMonitored(String topic) {
        return this.monitored.containsKey(topic);
    }
    public void monitorCol(String topic) {
        if (!isMonitored(topic)) {
            this.monitored.computeIfAbsent(topic, k -> new KafkaTopicStat(universalStat, topic, executor.getKafkaConsumer(topic)));
        }
        int records = monitored.get(topic).getKafkaConsumer().getNParts();

        for (int i = 0; i < records; i++) {
            monitorCol(topic, i);
        }
    }
    public void calcQueryStats(Subquery sql) {
        String table = sql.getSource().getName();
        String topic = streamTopicTable.getTopic(table);
        log.debug("calcQueryStats table {} topic {}", table, topic);
        if (!isMonitored(topic)) {
            log.debug("topic {} is not monitored", topic);
            this.monitored.computeIfAbsent(topic, k -> new KafkaTopicStat(universalStat, topic, executor.getKafkaConsumer(topic)));
        }
        this.monitored.get(topic).calcQueryStats(sql);

    }
    public void monitorCol(String topic, String col) {

    }
    public void monitorCol(String topic, int pos) {
        log.info("Monitoring column " + pos + " of topic " + topic);
        if (executor.getKafkaConsumer(topic) == null) {
            executor.setKafkaConsumers(topic);
        }
        if (!this.monitored.containsKey(topic)) {
            this.monitored.put(topic, new KafkaTopicStat(universalStat, topic, executor.getKafkaConsumer(topic)));
        }
        if (this.monitored.get(topic).contains(pos)) {
            return;
        }
        log.debug("Monitoring position {}", pos);
        this.monitored.get(topic).add(pos);
    }
    public void monitorCol(String topic, List<Integer> positions) {
        log.info("Monitoring column " + positions.size() + " of topic " + topic);
        for (Integer pos : positions) {
            monitorCol(topic, pos);
        }
    }

    public void unmonitorCol(String topic) {
        if (!this.monitored.containsKey(topic)) {
            return;
        }
        log.trace("Unmonitoring topic {}", topic);
        monitored.get(topic).stopMonitoring();
    }

    public void unmonitorCol(String topic, int pos) {
        if (!this.monitored.containsKey(topic)) {
            return;
        }
        log.trace("Unmonitoring topic {} position {}", topic, pos);
        this.monitored.get(topic).remove(pos);
        if (this.monitored.get(topic).isEmpty()) {
            monitored.get(topic).stopMonitoring();
            this.monitored.remove(topic);
        }
    }
    public void unmonitorCol(String topic, List<Integer> positions) {
        for (Integer pos : positions) {
            unmonitorCol(topic, pos);
        }
    }
    public void close() {
        for (KafkaTopicStat stat : monitored.values()) {
            unmonitorCol(stat.topic);
        }
    }

    private static class KafkaTopicStat{
        private final UniversalStat universalStat;
        private final KafkaConsumer kafkaConsumer;
        private final String topic;
        private volatile boolean monitoring = false;
        private final List<Integer> positions = Collections.synchronizedList(new ArrayList<>());
        private List<List<String>> buffer = Collections.synchronizedList(new ArrayList<>());
        public boolean conceptDrift;
        private double driftThreshold = 0.1;
        private Duration pollDuration;
        private final Duration minPollDuration = Duration.ofMillis(100);
        private final Duration maxPollDuration = Duration.ofSeconds(10);
        private Double rowsPerSecond;
        private float pollRate;
        private final float minPollRate = 0.1f;
        private final float maxPollRate = 10.0f;
        private final float adjustmentFactor = 0.9f;
        private final ExecutorService monitorPool = Executors.newCachedThreadPool();
        private boolean debug = false;
        private static StreamTopicTable streamTopicTable = StreamTopicTable.getInstance();

        KafkaTopicStat(UniversalStat universalStat, String topic, KafkaConsumer kafkaConsumer) {
            this.universalStat = universalStat;
            this.kafkaConsumer = kafkaConsumer;
            this.kafkaConsumer.connect();
            this.topic = topic;
            this.pollDuration = Duration.ofSeconds(5);
            this.pollRate = this.minPollRate;
            startMonitoring();
        }

        public KafkaConsumer getKafkaConsumer() {
            return kafkaConsumer;
        }

        public void add(Integer pos) {
            this.positions.add(pos);
        }

        public boolean contains(Integer pos) {
            return this.positions.contains(pos);
        }
        public void remove(Integer pos) {
            this.positions.remove(pos);
        }
        public boolean isEmpty() {
            return this.positions.isEmpty();
        }

        private void startMonitoring() {
            monitoring = true;
            monitorPool.submit(this::monitorStream);
        }

        public void stopMonitoring() {
            monitoring = false;
        }

        public boolean matchNum(String first, String second, String operator){
            try {
                double firstNum = Double.parseDouble(first.trim());
                double secondNum = Double.parseDouble(second.trim());
                switch (operator) {
                    case ">":
                        return firstNum > secondNum;
                    case "<":
                        return firstNum < secondNum;
                    case ">=":
                        return firstNum >= secondNum;
                    case "<=":
                        return firstNum <= secondNum;
                    default:
                        return false;
                }
            } catch (NumberFormatException e) {
                return false;
            }
        }
        public void calcQueryStats(Subquery sql) {
            if ((rowsPerSecond == null)) {
                try {
                    Thread.sleep(pollDuration.toMillis());
                } catch (InterruptedException e) {
                    return;
                }
            }
            String table = sql.getSource().getName();
            String alias  = sql.getSource().getAlias();
            String topic = streamTopicTable.getTopic(table);
            List<Integer> selectCols = sql.getSelect().stream().map(var -> streamTopicTable.getColumn(table, var.getNameWithoutPrefix())).collect(Collectors.toList());

            List<Condition> consOr = sql.getWhere().getOrConditions();

// Pair: ((leftVar, rightVar), operator)
            Stream<Pair<Pair<Variable, Variable>, String>> varPairsOr = consOr.stream()
                    .map(c -> new Pair<>(new Pair<>(c.getLeftVar(), c.getRightVar()), c.getOperator()));

            List<Pair<Pair<Integer, String>, String>> varsLiteralPairsOr = varPairsOr
                    .filter(p -> p.getFirst().getSecond().isLiteral())
                    .map(p -> new Pair<>(
                            new Pair<>(
                                    streamTopicTable.getColumn(table, p.getFirst().getFirst().getNameWithoutPrefix()),
                                    p.getFirst().getSecond().getName()
                            ),
                            p.getSecond()
                    ))
                    .collect(Collectors.toList());

            List<Pair<Pair<Integer, Integer>, String>> varsVarsPairsOr = consOr.stream()
                    .filter(c -> !c.getRightVar().isLiteral())
                    .map(c -> new Pair<>(
                            new Pair<>(
                                    streamTopicTable.getColumn(table, c.getLeftVar().getNameWithoutPrefix()),
                                    streamTopicTable.getColumn(table, c.getRightVar().getNameWithoutPrefix())
                            ),
                            c.getOperator()
                    ))
                    .collect(Collectors.toList());

            List<Condition> consAnd = sql.getWhere().getAndConditions();

            Stream<Pair<Pair<Variable, Variable>, String>> varPairsAnd = consAnd.stream()
                    .map(c -> new Pair<>(new Pair<>(c.getLeftVar(), c.getRightVar()), c.getOperator()));
            List<Pair<Pair<Integer, String>, String>> varsLiteralPairsAnd = varPairsAnd
                    .filter(p -> p.getFirst().getSecond().isLiteral())
                    .map(p -> new Pair<>(
                            new Pair<>(
                                    streamTopicTable.getColumn(table, p.getFirst().getFirst().getNameWithoutPrefix()),
                                    p.getFirst().getSecond().getName()
                            ),
                            p.getSecond()
                    ))
                    .collect(Collectors.toList());

            List<Pair<Pair<Integer, Integer>, String>> varsVarsPairsAnd = consAnd.stream()
                    .filter(c -> !c.getRightVar().isLiteral())
                    .map(c -> new Pair<>(
                            new Pair<>(
                                    streamTopicTable.getColumn(table, c.getLeftVar().getNameWithoutPrefix()),
                                    streamTopicTable.getColumn(table, c.getRightVar().getNameWithoutPrefix())
                            ),
                            c.getOperator()
                    ))
                    .collect(Collectors.toList());

            int matchedRows = 0;

            int bufferSize = 0;
            long rowsSize = 0L;
            for (List<String> row : buffer) {
                long rowSize = 0L;
                for (Integer i : selectCols) {
                    if (i != null && i < row.size()) {
                        String col = row.get(i);
                        rowSize += col.getBytes(StandardCharsets.UTF_8).length ;
                    }
                }
                rowsSize += rowSize;
                boolean matched = varsLiteralPairsOr.isEmpty() && varsVarsPairsOr.isEmpty();

                for (Pair<Pair<Integer, String>, String> pair : varsLiteralPairsOr) {
                    Pair<Integer,String> p = pair.getFirst();
                    String operator = pair.getSecond();
                    switch (operator) {
                        case "=":
                            matched |= row.get(p.getFirst()).equals(p.getSecond());
                            break;
                        case "!=":
                            matched |= !row.get(p.getFirst()).equals(p.getSecond());
                            break;
                        default:
                            matched |= matchNum(row.get(p.getFirst()), p.getSecond(), operator);
                    }
                }
                for (Pair<Pair<Integer, Integer>, String> pair : varsVarsPairsOr) {
                    Pair<Integer,Integer> p = pair.getFirst();
                    String operator = pair.getSecond();
                    switch (operator) {
                        case "=":
                            matched |= row.get(p.getFirst()).equals(row.get(p.getSecond()));
                            break;
                        case "!=":
                            matched |= !row.get(p.getFirst()).equals(row.get(p.getSecond()));
                            break;
                        default:
                            matched |= matchNum(row.get(p.getFirst()), row.get(p.getSecond()), operator);
                    }
                }
                for (Pair<Pair<Integer, String>, String> pair : varsLiteralPairsAnd) {
                    Pair<Integer,String> p = pair.getFirst();
                    String operator = pair.getSecond();
                    switch (operator) {
                        case "=":
                            matched &= row.get(p.getFirst()).equals(p.getSecond());
                            break;
                        case "!=":
                            matched &= !row.get(p.getFirst()).equals(p.getSecond());
                            break;
                        default:
                            matched &= matchNum(row.get(p.getFirst()), p.getSecond(), operator);
                    }
                }
                for (Pair<Pair<Integer, Integer>, String> pair : varsVarsPairsAnd) {
                    Pair<Integer,Integer> p = pair.getFirst();
                    String operator = pair.getSecond();
                    switch (operator) {
                        case "=":
                            matched &= row.get(p.getFirst()).equals(row.get(p.getSecond()));
                            break;
                        case "!=":
                            matched &= !row.get(p.getFirst()).equals(row.get(p.getSecond()));
                            break;
                        default:
                            matched &= matchNum(row.get(p.getFirst()), row.get(p.getSecond()), operator);
                    }
                }
                if (matched) {
                    matchedRows++;
                }
                bufferSize++;
            }

            Float timeout = sql.getTimeout();
            long millis = pollDuration.toMillis();
            if (millis <= 0) {
                millis = 1;
            }
            double rps = (bufferSize * 1000.0) / millis;
            if (rps > Double.MAX_VALUE) {
                rps = Double.MAX_VALUE;
            } else if (rps < 0) {
                rps = 0.0;
            }

            rowsPerSecond = rps;

            double matchedRowsPercentage = matchedRows / (double) bufferSize;
            double expectedRowsOneSecond = matchedRowsPercentage * rowsPerSecond;

            double estimatedRows = expectedRowsOneSecond * timeout.doubleValue();
            log.info(String.format("Matched %d rows in buffer of size %d %.2f, expecting %.2f rows per second, %.2f in total with timout %.2f", matchedRows, bufferSize, matchedRowsPercentage, expectedRowsOneSecond, estimatedRows, timeout));
            long rows = (long) Math.min( estimatedRows, Long.MAX_VALUE);
            int width = bufferSize > 0 ? (int) rowsSize / bufferSize : 0;
            long sizeBytes = (long) Math.min( width * rows, Long.MAX_VALUE);
            double executionTimeMs = timeout;
            QueryStats qs = new QueryStats(rows, width, sizeBytes, executionTimeMs);
            universalStat.putStat(sql.getSource().getSystem(), sql.getSource().getName(), sql, qs);
        }
        private void collectStats() {
            log.info("Collecting stats for {} positions {}", this.topic, this.positions);
            //System.out.println("Collecting stats, key positions: " + keyPositions);
            buffer = kafkaConsumer.streamRecords(pollDuration)
                    .collect(Collectors.toList());
        }

        private void calcStats() {
            Map<Integer, List<Double>> numericValues = new HashMap<>();
            Map<Integer, Map<String, Integer>> frequencyMap = new HashMap<>();
            Map<Integer, Integer> nullCount = new HashMap<>();

            AtomicInteger numRecords = new AtomicInteger();
            buffer.forEach(row -> {
                for (int i = 0; i < positions.size(); i++) {
                    numRecords.getAndIncrement();
                    int pos = positions.get(i);
                    String val = row.get(pos);

                    if (val == null) {
                        nullCount.put(pos, nullCount.getOrDefault(pos, 0) + 1);
                    } else {
                        try {
                            double num = Double.parseDouble(val);
                            numericValues.computeIfAbsent(pos, k -> new ArrayList<>()).add(num);

                            frequencyMap.computeIfAbsent(pos, k -> new HashMap<>())
                                    .merge(val, 1, Integer::sum);

                        } catch (NumberFormatException e) {
                            frequencyMap.computeIfAbsent(pos, k -> new HashMap<>())
                                    .merge(val, 1, Integer::sum);
                        }
                    }
                }
            });
            if(debug) {
                log.info("Parsed stats for {} positions {} buffer len {}", this.topic, this.positions, buffer.size());
            }
            for (Integer pos : numericValues.keySet()) {
                //log.debug(pos + " " + numericValues.get(pos));
            }
            for (Integer pos : frequencyMap.keySet()) {
                for (String val : frequencyMap.get(pos).keySet()) {
                   //log.debug(pos + " " + val +" "+ frequencyMap.get(pos).get(val));
                }
            }
            List<Integer> actual_pos = new ArrayList<>();
            actual_pos.addAll(nullCount.keySet());
            actual_pos.addAll(numericValues.keySet());
            actual_pos.addAll(frequencyMap.keySet());
            //log.debug("Actual positions {}", actual_pos);
            for (int pos : actual_pos) {
                List<Double> nums = numericValues.getOrDefault(pos, new ArrayList<>());
                Map<String, Integer> freqs = frequencyMap.getOrDefault(pos, new HashMap<>());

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

                double nullFraction = rowCount > 0 ? (double) nullCount.getOrDefault(pos, 0) / rowCount : 0.0;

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

                //log.info("Collecting stats for {}{} column {}", topic, column, columnStats);
                universalStat.putStat("kafka", topic, column, columnStats);

            }
        }


        private void monitorStream() {
            Map<String, Double> previousAverages = new HashMap<>();
            while (monitoring) {
                try {
                    collectStats();
                    calcStats();
                    //log.debug("Stats collected");
                    conceptDrift = false;

                    List<Pair<String, Stat>> stats = universalStat.getSourceStat("kafka");
                    for (Pair<String, Stat> statsPair : stats) {
                        String name = statsPair.getFirst();
                        Stat stat = statsPair.getSecond();
                        //log.info(stat.toString());
                        if (stat.getAvg()!= null) {
                            double currentAvg = stat.getAvg();

                            if (previousAverages.containsKey(name)) {
                                double previousAvg = previousAverages.get(name);
                                double relativeChange = Math.abs(currentAvg - previousAvg) / (previousAvg == 0 ? 1 : previousAvg);
                                if (relativeChange > driftThreshold) {
                                    conceptDrift = true;
                                    if(debug) {
                                        log.warn(String.format(
                                                "Concept drift detected at %s: previous=%.2f, current=%.2f",
                                                name, previousAvg, currentAvg
                                        ));
                                    }
                                }
                            }

                            previousAverages.put(name, currentAvg);
                        }
                    }

                    adjustPollingParameters(conceptDrift);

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
            kafkaConsumer.close();
        }
        private void adjustPollingParameters(boolean driftDetected) {
            /*
            inm times of uncertainty monitor consonantly and diligently
            else ease resource consumption
             */
            if (driftDetected) {
                pollRate = Math.max(minPollRate, pollRate * adjustmentFactor);

                long newDuration = Math.min(
                        maxPollDuration.toMillis(),
                        (long) (pollDuration.toMillis() / adjustmentFactor)  // divide = increase duration
                );
                pollDuration = Duration.ofMillis(newDuration);

                if(debug) {
                    log.warn(String.format("Concept drift: pollRate=%.2fs, pollDuration=%dms",
                            pollRate, pollDuration.toMillis()));
                }
            } else {
                pollRate = Math.min(maxPollRate, pollRate / adjustmentFactor);

                long newDuration = Math.max(
                        minPollDuration.toMillis(),
                        (long) (pollDuration.toMillis() * adjustmentFactor) // multiply = decrease duration
                );
                pollDuration = Duration.ofMillis(newDuration);

                    if(debug) {
                        log.info(String.format("Stable: pollRate=%.2fs, pollDuration=%dms",
                                pollRate, pollDuration.toMillis()));
                    }
            }
        }
    }
}