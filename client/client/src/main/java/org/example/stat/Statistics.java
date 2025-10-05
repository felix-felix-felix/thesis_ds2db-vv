package org.example.stat;

import io.vertx.core.logging.LoggerFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.conf.StreamTopicTable;
import org.example.sql.SqlQuerey;
import org.example.sql.Subquery;
import org.example.sql.Table;
import org.example.stat.collectors.*;
import org.example.connection.Executor;
import org.example.util.InitUtil;

import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;


public class Statistics {
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(Statistics.class);
    private final UniversalStat universalStat;
    private final KafkaStat kafkaStat;
    private final PostgresStat postgresStat;
    private StreamTopicTable streamTopicTable = StreamTopicTable.getInstance();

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

    public void requestStat(SqlQuerey sqlQuery) {
        Table stream = sqlQuery.getJoin().getLeftSource().isStream() ? sqlQuery.getJoin().getLeftSource() : sqlQuery.getJoin().getRightSource();
        String streamVar = sqlQuery.getJoin().getLeftSource().isStream() ? sqlQuery.getJoin().getLeftVar().getNameWithoutPrefix() :   sqlQuery.getJoin().getRightVar().getNameWithoutPrefix();
        String streamSystem = stream.getSystem();
        String streamTopic = streamTopicTable.getTopic(streamVar);
        Integer streamPosition = streamTopicTable.getColumn(streamSystem, streamVar);
        log.debug("requesting stats for {} {}-{} {}-{}", stream.getSystem(), stream.getName(), streamTopicTable.getTopic(stream.getName()), streamVar, streamTopicTable.getColumn(stream.getName(),streamVar));
        requestStat(stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar));
        Table table =  sqlQuery.getJoin().getLeftSource().isStream() ? sqlQuery.getJoin().getRightSource() : sqlQuery.getJoin().getLeftSource();
        String tableVar = sqlQuery.getJoin().getLeftSource().isStream() ? sqlQuery.getJoin().getRightVar().getNameWithoutPrefix() : sqlQuery.getJoin().getLeftVar().getNameWithoutPrefix();
        requestStat(table.getSystem(), table.getName(), tableVar);
        for (Subquery subquery : sqlQuery.getSubquery()){
            String system = subquery.getSource().getSystem();
            switch (system.toLowerCase()) {
                case "postgres":
                case "postgresql":
                   postgresStat.collectStats(subquery);
                   break;
               case "kafka":
                   kafkaStat.calcQueryStats(subquery);
                   break;
               default:
                   log.warn("Unsupported system {}", system);
            }
        }
    }

    public void requestStat(String system, String table) {
        log.info(String.format("Requesting monitoring %s table %s", system, table));
        switch (system.toLowerCase()) {
            case "postgres":
            case "postgresql":
                postgresStat.collectStats(table);
                break;
            case "kafka":
                kafkaStat.monitorCol(table);
                break;
            default:
                log.warn("System {} not supported", system);
        }
    }

    public void requestStat(String system, String table, String col) {
        log.info(String.format("Requesting monitoring %s table %s col %s", system, table, col));
        switch (system.toLowerCase()) {
            case "postgres":
            case "postgresql":
                postgresStat.collectStats(table, col);
                break;
            case "kafka":
                log.error("Monitoring system {} table {} col {} is not supported for stream data", system, table, col);
                break;
            default:
                log.warn("System {} not supported", system);
        }
    }

    public void requestStat(String system, String table, Integer position) {
        log.info(String.format("Requesting monitoring %s table %s position %s", system, table, position));
        switch (system.toLowerCase()) {
            case "postgres":
            case "postgresql":
                postgresStat.collectStats(table, Collections.singletonList(position));
                break;
            case "kafka":
                kafkaStat.monitorCol(table, position);
                break;
            default:
                log.warn("System {} not supported", system);
        }
    }

    public void requestStat(String system, String table, List<Integer> positions) {
        log.info(String.format("Requesting monitoring %s table %s positions %s", system, table, positions));
        switch (system.toLowerCase()) {
            case "postgres":
            case "postgresql":
                postgresStat.collectStats(table, positions);
                break;
            case "kafka":
                kafkaStat.monitorCol(table, positions);
                break;
            default:
                log.warn("System {} not supported", system);
        }
    }

    public Stat getStat(Subquery sqlQuery) {
        return universalStat.getStat(sqlQuery);
    }
    public Stat getStat(String system, String table, String col) {
        waitForStat(system, table, col, 15);
        return universalStat.getStat(system, table, col);
    }

    public Stat getStat(String system, String table, Integer position) {
        waitForStat(system, table, position, 50);
        return universalStat.getStat(system, table, position);
    }

    public List<Stat> getStat(String system, String table, List<Integer> positions) {
        waitForStats(system, table, positions, 15);
        return positions.stream()
                .map(p -> universalStat.getStat(system, table, p))
                .toList();
    }

    private void waitForStat(String system, String table, String col, int maxTries) {
        int i = 0;
        while (!universalStat.statExists(system, table, col) && i < maxTries) {
            i++;
            sleep(100);
        }
    }

    private void waitForStat(String system, String table, Integer position, int maxTries) {
        int i = 0;
        while (!universalStat.statExists(system, table, position) && i < maxTries) {
            i++;
            sleep(100);
        }
    }

    private void waitForStats(String system, String table, List<Integer> positions, int maxTries) {
        int i = 0;
        while (positions.stream().anyMatch(p -> !universalStat.statExists(system, table, p)) && i < maxTries) {
            i++;
            sleep(100);
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            log.error(e.getMessage());
            Thread.currentThread().interrupt();
        }
    }
    public void close() {
        log.info("Shutting down statistics module");
        postgresStat.close();
        kafkaStat.close();
    }

    public static void main(String[] args) {
        String sql = "SELECT l.l_orderkey, l.l_quantity, o.o_totalprice\n" +
                "FROM postgresql.pgdb.lineitem AS l\n" +
                "         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey\n" +
                "    LIMIT 500\n" +
                "TIMEOUT 50.0;";

        SqlQuerey sqlQuerey = new SqlQuerey(sql);
        Executor executor = new Executor();
        InitUtil initUtil = new InitUtil(executor);
        InitUtil.initKafkaTPCH();
        Statistics statistics = new Statistics(executor);
        statistics.requestStat(sqlQuerey);

        try {
            Thread.sleep(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // restore interrupt status
        }

        UniversalStat universalStat = statistics.getUniversalStat();
        System.out.println("\n\n\n\n\n\n\n\n\n\n");
        System.out.println(universalStat);
        System.out.println("\n\n\n\n\n\n\n\n\n\n");
        statistics.close();
        executor.close();
    }
}