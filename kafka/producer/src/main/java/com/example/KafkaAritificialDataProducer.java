package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import org.apache.commons.math3.distribution.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

import java.io.*;
import java.nio.file.*;
import java.text.SimpleDateFormat;

public class KafkaAritificialDataProducer {

    private static final List<String> DISTRIBUTIONS = Arrays.asList(
            "uniform", "exponential", "gaussian", "pareto"
    );
    private static final Logger log = LoggerFactory.getLogger(KafkaAritificialDataProducer.class);

    public static String genRandomString(Random rand, int len) {
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            sb.append(rand.nextInt(10));
        }
        return sb.toString();
    }

    public static AbstractRealDistribution getDistribution(String distType, double mean, double stdDev) {
        switch (distType) {
            case "gaussian":
                return new NormalDistribution(mean, stdDev);
            case "uniform":
                return new UniformRealDistribution(mean - stdDev, mean + stdDev);
            case "exponential":
                return new ExponentialDistribution(mean);
            case "pareto":
                return new ParetoDistribution(mean, stdDev);
            default:
                throw new IllegalArgumentException("Unknown distribution: " + distType);
        }
    }

    public static void runFromConfig(String bootstrap, String topic, long seed, List<ConfigLine> configs) {
        Random rand = new Random(seed);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (ConfigLine cfg : configs) {
                log.info("Replaying: {}", cfg);
                AbstractRealDistribution dist = getDistribution(cfg.distType, cfg.mean, cfg.stdDev);
                long endTime = System.currentTimeMillis() + cfg.durationSec * 1000L;

                while (System.currentTimeMillis() < endTime) {
                    for (int i = 0; i < cfg.ratePerSec; i++) {
                        double value = dist.sample();
                        String data = genRandomString(rand, rand.nextInt(100));
                        int cond1 = rand.nextInt(2);
                        int cond2 = rand.nextInt(2);
                        int cond3 = rand.nextInt(2);
                        int cond4 = rand.nextInt(2);

                        String message = String.format(
                                "%d,\"%s\",%.0f,\"%s\",%d,%d,%d,%d",
                                System.currentTimeMillis(), cfg.distType, value, data, cond1, cond2, cond3, cond4
                        );
                        producer.send(new ProducerRecord<>(topic, null, message));
                    }
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        }
    }

    public static void genDataSet(String bootstrap, String topic, Float totalTimeHours, String csvFile) throws IOException {
        long seed = 42;
        Random rand = new Random(seed);

        List<ConfigLine> configs = new ArrayList<>();
        try (BufferedWriter writer = Files.newBufferedWriter(Paths.get(csvFile))) {
            writer.write("seed,distType,mean,stdDev,ratePerSec,durationSec\n");
            long totalTime = 0;
            while (totalTime < (60 * 60 * totalTimeHours)) {
                String distType = DISTRIBUTIONS.get(rand.nextInt(DISTRIBUTIONS.size()));
                double mean = 50 + rand.nextDouble() * 50;
                double stdDev = 5 + rand.nextDouble() * 20;
                long ratePerSec = 1 + rand.nextInt(100);
                long durationSec = 5 + rand.nextInt(16);
                totalTime += durationSec;
                ConfigLine cfg = new ConfigLine(seed, distType, mean, stdDev, ratePerSec, durationSec);
                seed = rand.nextLong();
                writer.write(cfg.toCsv() + "\n");
                writer.flush();
                configs.add(cfg);

            }
        }
    }

    public static List<ConfigLine> loadConfigFromCsv(String csvFile) throws IOException {
        List<ConfigLine> configs = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(Paths.get(csvFile))) {
            String header = reader.readLine();
            String line;
            while ((line = reader.readLine()) != null) {
                String[] parts = line.split(",");
                // seed, dist, mean, std dev, rate per sec, duration in sec
                configs.add(new ConfigLine(
                        Long.parseLong(parts[0]),
                        parts[1],
                        Double.parseDouble(parts[2]),
                        Double.parseDouble(parts[3]),
                        Long.parseLong(parts[4]),
                        Long.parseLong(parts[5])
                ));
            }
        }
        return configs;
    }

    public static void main(String[] args) throws Exception {
        String csvFile = "data_random_run.csv";
        Float totalTimeHours = 8.0f;
        String bootstrap = "kafka:29092";
        String topic = "random_data_topic";
        List<ConfigLine> configs;
        try {
            configs = loadConfigFromCsv(csvFile);
        } catch (IOException e) {
            genDataSet(bootstrap, topic, totalTimeHours, csvFile);
            configs = loadConfigFromCsv(csvFile);
        }
        if (configs.isEmpty()) {
            throw new IllegalArgumentException("CSV file is empty or invalid");
        }
        runFromConfig(bootstrap, topic, configs.get(0).seed, configs);
    }

    public static class ConfigLine {
        long seed;
        String distType;
        double mean;
        double stdDev;
        long ratePerSec;
        long durationSec;

        public ConfigLine(long seed, String distType, double mean, double stdDev, long ratePerSec, long durationSec) {
            this.seed = seed;
            this.distType = distType;
            this.mean = mean;
            this.stdDev = stdDev;
            this.ratePerSec = ratePerSec;
            this.durationSec = durationSec;
        }

        public String toCsv() {
            return String.format("%d,%s,%.4f,%.4f,%d,%d", seed, distType, mean, stdDev, ratePerSec, durationSec);
        }

        @Override
        public String toString() {
            return String.format("seed=%d dist=%s mean=%.2f stddev=%.2f rate=%d duration=%ds",
                    seed, distType, mean, stdDev, ratePerSec, durationSec);
        }
    }
}
