package org.example.stat;

import io.vertx.core.logging.LoggerFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.conf.StreamTopicTable;
import org.example.stat.collectors.*;
import org.example.connection.Executor;

import java.sql.SQLException;
import java.util.Collections;
import java.util.List;


public class Statistics {
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Statistics.class);
    private final UniversalStat universalStat;
    private final KafkaStat kafkaStat;
    private final PostgresStat postgresStat;

    public Statistics(Executor executor) {
        universalStat = new UniversalStat();
        kafkaStat = new KafkaStat(universalStat, executor);
        postgresStat = new PostgresStat(universalStat, executor);
    }

    public UniversalStat getUniversalStat() {
        return universalStat;
    }

    public KafkaStat getKafkaStat() {
        return kafkaStat;
    }

    public PostgresStat getPostgresStat() {
        return postgresStat;
    }



    public void getStat(String system, String table) {
        log.info(String.format("Monitoring %s table %s", system, table));
        if (system.equals("postgres")) {
            postgresStat.collectStats(table);
        }
        if (system.equals("kafka")) {
            kafkaStat.monitorCol(table);
        }
    }

    public ColumnStats getStat(String system, String table, String col) {
        log.info(String.format("Monitoring %s table %s col %s", system, table, col));
        if (system.equals("postgres") || system.equals("postgresql")) {
            postgresStat.collectStats(table, col);
        }
        if (system.equals("kafka")) {
            log.error("Monitoring system " + system + " table " + table + " col " + col + "is not supported for stream data");
        }
        int i = 0;
        while (!universalStat.statExists(system, table, col) && i < 15) {
            i++;
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                log.error(e.getMessage());
            }
        }
        return universalStat.getStat(system, table, col);
    }


    public ColumnStats getStat(String system, String table, Integer position) {
        log.info(String.format("Monitoring %s table %s position %s", system, table, position));
        if (universalStat.statExists(system, table, position)) {
            return universalStat.getStat(system, table, position);
        }
        if (system.equals("postgres")) {
            postgresStat.collectStats(table, Collections.singletonList(position));
        }
        if (system.equals("kafka")) {
            kafkaStat.monitorCol(table, position);
        }
        int i = 0;
        while (!universalStat.statExists(system, table, position) && (i < 50)) {
            i++;
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                log.error(e.getMessage());
            }
        }
        return universalStat.getStat(system, table, position);
    }
    public List<ColumnStats> getStat(String system, String table, List<Integer> positions) {
        log.info(String.format("Monitoring %s table %s positions %s", system, table, positions));
        if (system.equals("postgres")) {
            postgresStat.collectStats(table, positions);
        }
        if (system.equals("kafka")) {
            kafkaStat.monitorCol(table, positions);
        }
        int i = 0;
        while (positions.stream().map(position -> !universalStat.statExists(system, table, position)).count() > 0 && i < 15) {
            i++;
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                log.error(e.getMessage());
            }
        }
        return positions.stream().map(p -> universalStat.getStat(system, table, p)).toList();
    }
    public void close() {
        log.info("Shutting down statistics module");
        postgresStat.close();
        kafkaStat.close();
    }
}