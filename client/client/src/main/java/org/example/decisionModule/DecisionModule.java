package org.example.decisionModule;

import org.example.conf.StreamTopicTable;
import org.example.sql.JoinType;
import org.example.sql.SqlQuerey;
import org.example.sql.Subquery;
import org.example.sql.Table;
import org.example.stat.Statistics;
import org.example.stat.collectors.ColumnStats;
import org.example.stat.collectors.Stat;
import org.example.util.Pair;
import org.example.util.TraficCaptures;
import org.slf4j.LoggerFactory;

import java.util.*;


public class DecisionModule {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(DecisionModule.class);
    private static Statistics statistics;
    private static StreamTopicTable streamTopicTable = StreamTopicTable.getInstance();

    public DecisionModule(Statistics statistics) {
        this.statistics = statistics;
    }

    public static Pair<Table, JoinType> decide(SqlQuerey sqlQuerey) {
        Table targetTable = null;
        JoinType joinType = null;
        Random rand = new Random();

        statistics.requestStat(sqlQuerey);
        Stat statStream;
        Table stream = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getLeftSource() : sqlQuerey.getJoin().getRightSource();
        String streamVar = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix() :   sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix();
        String streamSystem = stream.getSystem();
        statStream = statistics.getStat(stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar));
        Subquery streamQuery = sqlQuerey.getSubquery().stream().filter(s->s.getSource().getSystem().equals(streamSystem)).findFirst().orElse(null);
        Stat streamQueryStat = statistics.getStat(streamQuery);
        Stat statTable;
        Table table =  sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getRightSource() : sqlQuerey.getJoin().getLeftSource();
        String tableVar = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix() : sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix();
        statTable = statistics.getStat(table.getSystem(), table.getName(), tableVar);
        Subquery tableQuery = sqlQuerey.getSubquery().stream().filter(s-> s.getSource().getSystem().equals(table.getSystem())).findFirst().orElse(null);
        Stat tableQueryStat = statistics.getStat(tableQuery);
        log.info("stream stat : {}", statTable);
        log.info("stream query stat : {}", streamQueryStat);
        log.info("table stat : {}", statTable);
        log.info("table query stat : {}", tableQueryStat);

        //log.info("universal stat : {}", statistics.getUniversalStat().toString());

        try {
            Map<String, Integer> valDistStream = statStream.getValueDistribution();
            Map<String, Integer> valDistTable = statTable.getValueDistribution();

            int sumStream = valDistStream.values().stream().mapToInt(Integer::intValue).sum();
            int sumTable = valDistTable.values().stream().mapToInt(Integer::intValue).sum();

            Set<String> onlyStream = new HashSet<>(valDistStream.keySet());
            onlyStream.removeAll(valDistTable.keySet());
            int sumOnlyStream = onlyStream.stream().mapToInt(valDistStream::get).sum();

            Set<String> onlyTable = new HashSet<>(valDistTable.keySet());
            onlyTable.removeAll(valDistStream.keySet());
            int sumOnlyTable = onlyTable.stream().mapToInt(valDistTable::get).sum();

            if (sumOnlyTable + sumOnlyStream > (sumStream + sumTable) / 2) {
                joinType = JoinType.SEMIJOIN;
            } else {
                joinType = JoinType.JOIN;
            }
            log.info(String.format("collected sumL %s, onlyL %s, sumR %s, onlyR %s", sumStream, sumOnlyStream, sumTable, sumOnlyTable));
           // log.info(String.format("stat left %s", statStream));
           // log.info(String.format("stat right %s", statTable));
        } catch (Exception e) {
            List<JoinType> randomJoinTypeList = new ArrayList<>();
            randomJoinTypeList.add(JoinType.SEMIJOIN);
            randomJoinTypeList.add(JoinType.JOIN);
            joinType = randomJoinTypeList.get(rand.nextInt(randomJoinTypeList.size()));
            log.error(e.getMessage() + statistics.getUniversalStat().toString());
            log.info(String.format("random join type is set %s", joinType));
        }
        try {
            Double streamSize = streamQueryStat.getSize();
            Double tableSize = tableQueryStat.getSize();
            if (streamSize > tableSize) {
                targetTable = stream;
                log.info(String.format("joining on side stream because stream size %s is larger than table %s", streamSize, tableSize));
            } else {
                targetTable = table;
                log.info(String.format("joining on side table becasue table size %s is larger than stream %s", tableSize, streamSize));
            }
        } catch (Exception e) {
            List<Table> randomTableList = new ArrayList<>();
            randomTableList.add(stream);
            randomTableList.add(table);
            targetTable = randomTableList.get(rand.nextInt(randomTableList.size()));
            log.error(e.getMessage() + statistics.getUniversalStat().toString());
            log.info(String.format("random table list is set %s", targetTable));
        }
        return new Pair<>(targetTable, joinType);
    }
}
