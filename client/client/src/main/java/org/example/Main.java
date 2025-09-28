package org.example;


import org.example.conf.Config;
import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;
import org.example.connection.Executors.TrinoContainerExecutor;
import org.example.decisionModule.DecisionModule;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.JoinType;
import org.example.sql.SqlQuerey;
import org.example.sql.Table;
import org.example.stat.Statistics;
import org.example.stat.collectors.ColumnStats;
import org.example.util.*;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/*
| Format      | Human-Readable | Schema Registry Required | Schema Evolution | Notes                         |
| ----------- | -------------- | ------------------------ | ---------------- | ----------------------------- |
| `JSON`      | Yes          | No                     | No             | Simple, no schema enforcement |
| `AVRO`      | No           | Yes                    | Yes            | Common enterprise format      |
| `PROTOBUF`  | No           | Yes                    | Yes            | Compact, supports nesting     |
| `DELIMITED` | Yes (CSV)    | No                     | No             | For basic data ingestion      |
| `JSON_SR`   | Yes          | Yes                    | Yes            | Combines JSON + schema mgmt   |
 */
public class Main {
    static Config config = new Config();
    private static final Logger log = LoggerFactory.getLogger(Main.class);
    static StreamTopicTable streamTopicTable = new StreamTopicTable();
    static Executor executor = new Executor();
    static InitUtil initUtil = new InitUtil(executor, streamTopicTable);
    static Statistics statistics = new Statistics(executor);
    static DecisionModule decisionModule = new DecisionModule(statistics, streamTopicTable);
    static DelegationEngine delegationEngine = new DelegationEngine(executor);
   /*
    public static void joinKafkaPsql(KsqlDBQueryExecutor kafka_executor, PostgresQueryExecutor postgres_executor) {
        Map<String, QueryExecutor> map = new HashMap<>();
        map.put("kafka", kafka_executor);
        map.put("postgresql", postgres_executor);
        DelegationEngine delegationEngine = new DelegationEngine(map);
        String createSql = "SELECT\n" +
                "  bs.tuple_id,\n" +
                "  bs.book_id,\n" +
                "  bs.author,\n" +
                "  bs.title,\n" +
                "  bs.linenumber,\n" +
                "  bs.line,\n" +
                "  bm.genre,\n" +
                "  bm.published_year\n" +
                "FROM kafka.book_stream_output_topic.book_stream AS bs,\n" +
                "postgresql.pgdb.books_meta AS bm\n" +
                "WHERE bs.book_id = bm.book_id\n" +
                "LIMIT 5;";

        SqlQuerey sqlQuerey = new SqlQuerey(createSql);

        List<Object> resultObjs = new ArrayList<>();
        try {
            resultObjs = delegationEngine.execute(createSql);
         } catch (Exception e) {
            throw new RuntimeException(e);
        }
        for (Object obj : resultObjs) {
            if (obj instanceof ResultSet) {
                try {
                    assert ((ResultSet) obj).getRow() == 5;
                } catch (SQLException e) {
                    throw new RuntimeException(e);
                }
            }
            if (obj instanceof BatchedQueryResult) {
                try {
                    assert ((BatchedQueryResult) obj).get().size() == 5;
                }catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
            PrintOutput.printResult(obj);
        }
    SELECT bs.tuple_id, bs.book_id, bs.author, bs.title, bs.linenumber, bs.line,bm.genre, bm.published_year FROM kafka.book_stream_output_topic.book_stream AS bs, postgresql.pgdb.books_meta AS bm WHERE bs.book_id = bm.book_id TIMEOUT 60.0;
                String sql = """
                SELECT bs.tuple_id,
                bs.book_id,
                bs.author,
                bs.title,
                bs.linenumber,
                bs.line,
                bm.genre,
                bm.published_year
                FROM kafka.book_stream_output_topic.book_stream AS bs,
                postgresql.pgdb.books_meta AS bm
                WHERE bs.book_id = bm.book_id
                TIMEOUT 60.0;""";

        List<Object>  resultObjs2 = new ArrayList<>();
        try {
            resultObjs2 = delegationEngine.execute(sql);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        for (Object obj : resultObjs2) {
            if (obj instanceof ResultSet) {
                try {
                    assert ((ResultSet) obj).getRow() > 0;
                 } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
            if (obj instanceof BatchedQueryResult) {
                try {
                    assert ((BatchedQueryResult) obj).get().size() > 0;
                }catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
            if (obj instanceof List<?>) {
                assert ((List<?>) obj).size() > 0;
            }
            PrintOutput.printResult(obj);
        }
    }*/
    public static void runTestScripts() {
        int n = 2;
        String[] scripts = new String[n];
        for (int i = 0; i < n; i++) {
            try {
                scripts[i] =  FileUtil.fileToString("/home/felix/Documents/tuBerlin/hws24/ba/thesis_ds2db-vv/client/client/src/main/java/org/example/delegationEngine/testQueries/testQuery" +(i<9 ? "0" : "") +  (i + 1) + ".sql");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        for (String script : scripts) {
            List<Object> resultObjs = new ArrayList<>();
            try {
                resultObjs = runQuery(script);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
            for (Object obj : resultObjs) {
                PrintOutput.printResult(obj);
            }
        }
    }
    public static void receiveQuery() {
        Scanner scanner = new Scanner(System.in);
        while (true) {
            System.out.print("SQL> ");
            String query = scanner.nextLine().trim();

            if (query.equalsIgnoreCase("exit") || query.equalsIgnoreCase("quit")) {
                System.out.println("Exiting...");
                break;
            }

            if (query.isEmpty()) {
                continue;
            }
            try {
                SqlQuerey sqlQuerey = new SqlQuerey(query);
                log.info("SQL query successfully parsed: " + sqlQuerey);
            } catch (Exception e) {
                System.out.println(e.getMessage());
                continue;
            }
            try {
                List<Object> objs = runQuery(query);
                for (Object obj : objs) {
                    PrintOutput.printResult(obj);
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
        scanner.close();
    }
    public static void mointor(SqlQuerey sqlQuerey) {
        ColumnStats statStream;
        Table stream = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getLeftSource() : sqlQuerey.getJoin().getRightSource();
        String streamVar = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix() :   sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix();
        statistics.requestStat(stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar));
        statStream = statistics.getStat(stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar));

        ColumnStats statTable;
        Table table =  sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getRightSource() : sqlQuerey.getJoin().getLeftSource();
        String tableVar = sqlQuerey.getJoin().getLeftSource().isStream() ? sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix() : sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix();
        statistics.requestStat(table.getSystem(), table.getName(), tableVar);
        statTable = statistics.getStat(table.getSystem(), table.getName(), tableVar);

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

                log.info(String.format("collected sumL %s, onlyL %s, sumR %s, onlyR %s", sumStream, sumOnlyStream, sumTable, sumOnlyTable));
                log.info(String.format("stat left %s", statStream));
                log.info(String.format("stat right %s", statTable));
            } catch (Exception e) {
                log.error(e.getMessage() + statistics.getUniversalStat().toString());
            }
        }else {
            log.info(String.format("stat not ready yet stream %s.%s.key[%s] table %s.%s.%s",stream.getSystem(), streamTopicTable.getTopic(stream.getName()), streamTopicTable.getColumn(stream.getName(), streamVar), table.getSystem(), table.getName(), tableVar) + statistics.getUniversalStat().toString());
        }
    }

    public static List<Object> runQuery(String query) throws Exception {

        log.info("Executing query {}", query);
        List<Object> output = new ArrayList<>();
        final Table postgresTable = new Table("postgresql", "pgdb", "random_data");
        final Table kafkaTable = new Table("kafka", "random_data_topic", "random_stream");
        log.info("Joining on side postgres with join type regular join " + query);
        SqlQuerey sqlQuerey1 = new SqlQuerey(query);
        sqlQuerey1.setJoinSide(postgresTable);
        sqlQuerey1.setJoinType(JoinType.JOIN);
        //mointor(sqlQuerey1);
        Object result1 = execute(sqlQuerey1, query);
        //PrintOutput.printResult(result1);
        output.add(result1);
        log.info("Joining on side postgres with join type semi join " + query);
        SqlQuerey sqlQuerey2 = new SqlQuerey(query);
        sqlQuerey2.setJoinSide(postgresTable);
        sqlQuerey2.setJoinType(JoinType.SEMIJOIN);
        //mointor(sqlQuerey2);
        Object result2 = execute(sqlQuerey2, query);
        //PrintOutput.printResult(result2);
        output.add(result2);
        log.info("Joining on side kafka with join type regular join " + query);
        SqlQuerey sqlQuerey3 = new SqlQuerey(query);
        sqlQuerey3.setJoinSide(kafkaTable);
        sqlQuerey3.setJoinType(JoinType.JOIN);
        //mointor(sqlQuerey3);
        Object result3 = execute(sqlQuerey3, query);
        //PrintOutput.printResult(result3);
        output.add(result3);
        log.info("Joining on side kafka with join type semi join " + query);
        SqlQuerey sqlQuerey4 = new SqlQuerey(query);
        sqlQuerey4.setJoinSide(kafkaTable);
        sqlQuerey4.setJoinType(JoinType.SEMIJOIN);
        //mointor(sqlQuerey4);
        Object result4 = execute(sqlQuerey4, query);
        System.out.println("Output = " + result4);
        // PrintOutput.printResult(result4);
        output.add(result4);
        /*
        SqlQuerey sqlQuerey = new SqlQuerey(query);
        sqlQuerey = decisionModule.decide(sqlQuerey);
        if (sqlQuerey.getJoinSource() == null || sqlQuerey.getJoinType() == null) {
            log.error(String.format("SQL query %s failed to set join type or side", query));
        } else {
            Object out = delegationEngine.execute(sqlQuerey);
        }

        */
        return output;
    }

    public static Object execute(SqlQuerey query, String trinoQuery) throws Exception {
        // Start both executions in parallel
        SqlQuerey finalQuery = query;

        CompletableFuture<Object> delegationFuture = CompletableFuture.supplyAsync(() -> {
            long start = System.currentTimeMillis();
            try {
                // execute parrallel subqueries and collect stat
                CompletableFuture<SqlQuerey> queryFuture =
                        CompletableFuture.supplyAsync(() -> delegationEngine.executeSubqueries(finalQuery).join());
                CompletableFuture<Void> monitorFuture =
                        CompletableFuture.runAsync(() -> mointor(finalQuery));

                return CompletableFuture.allOf(queryFuture, monitorFuture)
                        .thenApply(v -> {
                            SqlQuerey sqlQuerey = queryFuture.join();
                            try {
                                Object res = delegationEngine.execute(sqlQuerey);
                                long duration = System.currentTimeMillis() - start;
                                log.info("delegationEngine execution took " + duration + " ms");
                                return res;
                            } catch (Exception e) {
                                e.printStackTrace();
                            }
                            return null;
                        })
                        .join();
            } catch (Exception e) {
                log.error("Delegation execution failed: {}", e.getMessage(), e);
                return null;
            }
        });

        CompletableFuture<Object> trinoFuture = CompletableFuture.supplyAsync(() -> {
            long start = System.currentTimeMillis();
            try {
                Object res = TrinoContainerExecutor.execute(new SqlQuerey(trinoQuery.replace("pgdb", "public")).toStringTrino());
                long duration = System.currentTimeMillis() - start;
                log.info("TrinoContainerExecutor execution took " + duration + " ms");
                return res;
            } catch (Exception e) {
                log.error(e.getMessage());
            }
            return null;
        });

        CompletableFuture.allOf(delegationFuture, trinoFuture).join();
        Object resultDelegation = delegationFuture.get();
        //Object resultTrino = trinoFuture.get();
        log.info("Both executions completed.");
        if (resultDelegation != null) {
            PrintOutput.printResult(resultDelegation);
        } else {
            log.error("resultDelegation is null");
        }
        /*
        if (resultTrino != null) {
            PrintOutput.printResult(resultTrino);
        } else {
            log.error("resultTrino is null");
        }
*/
        return resultDelegation;
    }
    public static void runRandomQuery() {
        List<String> selectPool = new ArrayList<>(List.of(
                "k.timestamp",
                "k.dist",
                "k.key",
                "k.data",
                "k.cond1",
                "k.cond2",
                "k.cond3",
                "k.cond4",
                "p.id",
                "p.date",
                "p.data",
                "p.cond1",
                "p.cond2",
                "p.cond3",
                "p.cond4"
        ));
        List<Pair<String, String>> wherePoolExclusiv = new ArrayList<>(List.of(
                new Pair<>("p.cond1 = 0", "k.cond1 = 1"),
                new Pair<>("p.cond2 = 0", "k.cond2 = 1"),
                new Pair<>("p.cond3 = 0", "k.cond3 = 1"),
                new Pair<>("p.cond4 = 0", "k.cond4 = 1"),
                new Pair<>("k.cond1 = 0", "k.cond1 = 1"),
                new Pair<>("k.cond2 = 0", "k.cond2 = 1"),
                new Pair<>("k.cond3 = 0", "k.cond3 = 1"),
                new Pair<>("k.cond4 = 0", "k.cond4 = 1")
        ));
        List<String> wherePool = new ArrayList<>(List.of(
                "k.cond1 = p.cond1",
                "k.cond1 = p.cond2",
                "k.cond1 = p.cond3",
                "k.cond1 = p.cond4",
                "k.cond2 = p.cond1",
                "k.cond2 = p.cond2",
                "k.cond2 = p.cond3",
                "k.cond2 = p.cond4",
                "k.cond3 = p.cond1",
                "k.cond3 = p.cond2",
                "k.cond3 = p.cond3",
                "k.cond3 = p.cond4",
                "k.cond4 = p.cond1",
                "k.cond4 = p.cond2",
                "k.cond4 = p.cond3",
                "k.cond4 = p.cond4"
        ));
        int seed = 42;
        Random rnd = new Random(seed);
        Duration duration = Duration.ofHours(4);

        //duration = Duration.ofMinutes(20);
        long startTime = System.currentTimeMillis();
        while (startTime + duration.toMillis() > System.currentTimeMillis()) {
            Collections.shuffle(selectPool, rnd);
            List<String> selectedCols = selectPool.subList(0, 3 + rnd.nextInt(4));
            String select = String.join(", ", selectedCols);

            List<String> whereClauses = new ArrayList<>();

            Collections.shuffle(wherePool, rnd);
            int whereCount = 1 + rnd.nextInt(3);
            whereClauses.addAll(wherePool.subList(0, whereCount));

            if (rnd.nextBoolean()) {
                Pair<String, String> excl = wherePoolExclusiv.get(rnd.nextInt(wherePoolExclusiv.size()));
                whereClauses.add(excl.getFirst());
                whereClauses.add(excl.getSecond());
            }

            String where = whereClauses.isEmpty() ? "" : " AND " + String.join(" AND ", whereClauses);
            String limit = "LIMIT " + rnd.nextInt(500);
            String timeout = "TIMEOUT " + rnd.nextFloat(60.0f);
            int lim = rnd.nextInt(3);
            String restriction = limit + "\n" + timeout;
            String query = String.format("""
                    SELECT %s
                    FROM postgresql.pgdb.random_data AS p,
                         kafka.random_data_topic.random_stream AS k
                    WHERE k.key = p.id %s
                    %s""", select, where, restriction);
            System.out.println(query);
            try {
                List<Object> objects = runQuery(query);
                PrintOutput.printResult(objects);
            } catch (Exception e) {
                log.error(e.getMessage());
            }
            seed = rnd.nextInt();
            rnd = new Random(seed);
        }
    }
    public static void runExperiment() {
        // wait for everything to start
        log.info("Starting experiment");
        if (!config.isInIdea()){
            try {
                Duration duration = Duration.ofMinutes(1);
                Thread.sleep(duration.toMillis());
            } catch (Exception e) {
                log.error(e.getMessage());
            }
        }
        TraficCaptures.startCapture();
        InitUtil.initKafkaRandomStream();
        InitUtil.initPostgresqlRandomData();
        executor.connect();

        //receiveQuery(delegationEngine);
        //joinKafkaPsql(kafka_executor, postgres_executor)
        runRandomQuery();


        statistics.close();
        executor.close();
        TraficCaptures.stopCapture();
    }



    public static void main(String[] args) {

        /*
        InitUtil.initKafkaRandomStream();
        InitUtil.initPostgresqlRandomData();
        String sql = """
                SELECT p.id, k.cond2, p.cond2 FROM postgresql.pgdb.random_data AS p, kafka.random_data_topic.random_stream AS k WHERE k.key = p.id AND k.cond2 = p.cond1 AND k.cond1 = p.cond4 AND k.cond2 = p.cond2 AND k.cond1 = 0 AND k.cond1 = 1 LIMIT 264 TIMEOUT 12.55197""";
        sql = """
                SELECT p.id, k.cond2, p.cond2 FROM postgresql.pgdb.random_data AS p, kafka.random_data_topic.random_stream AS k WHERE k.key = p.id TIMEOUT 12.55197""";
        SqlQuerey query = new SqlQuerey(sql);

        final Table postgresTable = new Table("postgresql", "pgdb", "random_data");
        final Table kafkaTable = new Table("kafka", "random_data_topic", "random_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.JOIN);
        //mointor(query);
        try {

            PrintOutput.printResult(delegationEngine.execute(query));
        }catch (Exception e) {
            e.printStackTrace();
        }
         */
        //InitUtil.initKafka();
        //InitUtil.initPostgresql();
        String sql = """
                SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20""";
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.JOIN);
        DelegationEngine delegationEngine = new DelegationEngine();
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        try {
            delegationEngine.execute(query1);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        //runExperiment();
    }
}
