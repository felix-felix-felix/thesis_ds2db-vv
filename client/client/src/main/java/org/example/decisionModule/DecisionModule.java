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
    private static StreamTopicTable streamTopicTable;

    public DecisionModule(Statistics statistics, StreamTopicTable streamTopicTable) {
        this.statistics = statistics;
        this.streamTopicTable = streamTopicTable;
    }

    public static Pair<Table, JoinType> decide(SqlQuerey sqlQuerey) {
        Table targetTable = null;
        JoinType joinType = null;

        statistics.requestStat(sqlQuerey);
        Stat statStream;
        Table stream = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getLeftSource() : sqlQuerey.getJoin().getRightSource();
        String streamVar = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix() :   sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix();
        String streamSystem = stream.getSystem();
        String streamTopic = streamTopicTable.getTopic(streamVar);
        Integer streamPosition = streamTopicTable.getColumn(streamSystem, streamVar);
        log.debug("requesting stats for {} {}-{} {}-{}", stream.getSystem(), stream.getName(), streamTopicTable.getTopic(stream.getName()), streamVar, streamTopicTable.getColumn(stream.getName(),streamVar));
        statistics.requestStat(stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar));
        statStream = statistics.getStat(stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar));
        Subquery streamQuery = sqlQuerey.getSubquery().stream().filter(s->s.getSource().getSystem().equals(streamSystem)).findFirst().orElse(null);
        Stat streamQueryStat = statistics.getStat(streamQuery);
        Stat statTable;
        Table table =  sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getRightSource() : sqlQuerey.getJoin().getLeftSource();
        String tableVar = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix() : sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix();
        statistics.requestStat(table.getSystem(), table.getName(), tableVar);
        statTable = statistics.getStat(table.getSystem(), table.getName(), tableVar);
        Subquery tableQuery = sqlQuerey.getSubquery().stream().filter(s-> s.getSource().getSystem().equals(table.getSystem())).findFirst().orElse(null);
        Stat tableQueryStat = statistics.getStat(tableQuery);
        log.info("stream stat : {}", statTable);
        log.info("stream query stat : {}", streamQueryStat);
        log.info("table stat : {}", statTable);
        log.info("table query stat : {}", tableQueryStat);

        log.info("universal stat : {}", statistics.getUniversalStat().toString());

        if (statStream != null && statTable != null) {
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

                if (sumStream > sumTable) {
                    targetTable = stream;
                } else {
                    targetTable = table;
                }
                if (sumOnlyTable + sumOnlyStream > (sumStream + sumTable) / 2) {
                    joinType = JoinType.SEMIJOIN;
                } else {
                    joinType = JoinType.JOIN;
                }
                log.info(String.format("collected sumL %s, onlyL %s, sumR %s, onlyR %s", sumStream, sumOnlyStream, sumTable, sumOnlyTable));
                log.info(String.format("stat left %s", statStream));
                log.info(String.format("stat right %s", statTable));
                return new Pair<>(targetTable, joinType);
            } catch (Exception e) {
                log.error(e.getMessage() + statistics.getUniversalStat().toString());
            }
        }else {
            log.info(String.format("stat not ready yet stream %s.%s.key[%s] table %s.%s.%s",stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar), table.getSystem(), table.getName(), tableVar) + statistics.getUniversalStat().toString());
        }

        List<Table> randomTableList = new ArrayList<>();
        randomTableList.add(stream);
        randomTableList.add(table);

        List<JoinType> randomJoinTypeList = new ArrayList<>();
        randomJoinTypeList.add(JoinType.SEMIJOIN);
        randomJoinTypeList.add(JoinType.JOIN);

        Random rand = new Random();

        targetTable = randomTableList.get(rand.nextInt(randomTableList.size()));
        joinType = randomJoinTypeList.get(rand.nextInt(randomJoinTypeList.size()));

        return new Pair<>(targetTable, joinType);
    }
}
