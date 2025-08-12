package com.example;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import org.apache.commons.math3.distribution.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

public class KafkaAritificialDataProducer {

    private static final List<String> DISTRIBUTIONS = Arrays.asList(
            "uniform", "exponential", "gaussian",  "pareto"
    );
    private static final Random RAND = new Random();
    private static final Logger log = LoggerFactory.getLogger(KafkaAritificialDataProducer.class);

    public static String genRandomString(int len) {
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            sb.append(RAND.nextInt(10));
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

    public static void run(String bootstrap, String topic) {

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            while (true) {
                String distType = DISTRIBUTIONS.get(RAND.nextInt(DISTRIBUTIONS.size()));
                double mean = 50 + RAND.nextDouble() * 50;
                double stdDev = 5 + RAND.nextDouble() * 20;

                long ratePerSec = RAND.nextLong(100);
                long durationSec = 5 + RAND.nextInt(16);

                log.info(String.format("[%d] Selected distribution: %s | mean=%.2f | stddev=%.2f | duration=%ds%n",
                        System.currentTimeMillis(), distType, mean, stdDev, durationSec));

                AbstractRealDistribution dist = getDistribution(distType, mean, stdDev);
                long endTime = System.currentTimeMillis() + durationSec * 1000L;

                while (System.currentTimeMillis() < endTime) {
                    for (int i = 0; i < ratePerSec; i++) {
                        double value = dist.sample();
                        String data = genRandomString(RAND.nextInt(100));
                        String message = String.format(
                                "{\"timestamp\":%d,\"dist\":\"%s\",\"value\":%.4f,\"data\":\"%s\"}",
                                System.currentTimeMillis(), distType, value, data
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

    public static void main(String[] args) {

        run("kafka:29092", "random-topic");
    }
}
