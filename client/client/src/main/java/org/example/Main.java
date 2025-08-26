package org.example;


import org.example.conf.Config;
import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;
import org.example.connection.Executors.TrinoContainerExecutor;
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
        ColumnStats statLeft;
        ColumnStats statRight;
        String systemLeft = sqlQuerey.getJoin().getLeftSource().getSystem();
        String tableLeft = sqlQuerey.getJoin().getLeftSource().getName();
        if (sqlQuerey.getJoin().getLeftSource().isStream()) {
           Integer varLeft = streamTopicTable.getColumn(tableLeft, sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix());
           if (varLeft == null) {
               log.debug(sqlQuerey.getJoin().getLeftVar().toString());
           }
            tableLeft = sqlQuerey.getJoin().getLeftSource().isStream() ? streamTopicTable.getTopic(tableLeft) : tableLeft;
            //log.info("Monitorin Join key " + systemLeft + " " + tableLeft + " " + varLeft );
            statLeft = statistics.getStat(systemLeft, tableLeft, varLeft);
        } else {
            String varLeft = sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix();
            //log.info("Monitorin Join key " + systemLeft + " " + tableLeft + " " + varLeft );
            statLeft = statistics.getStat(systemLeft, tableLeft, varLeft);
        }
        String systemRight = sqlQuerey.getJoin().getRightSource().getSystem();
        String tableRight = sqlQuerey.getJoin().getRightSource().getName();
        if (sqlQuerey.getJoin().getRightSource().isStream()) {
            Integer varRight = streamTopicTable.getColumn(tableRight, sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix());
            tableRight = sqlQuerey.getJoin().getRightSource().isStream() ? streamTopicTable.getTopic(tableRight) : tableRight;
            log.info(String.format("Monitoring Join key %s %s %d", systemRight, tableRight, varRight));
            statRight = statistics.getStat(systemRight, tableRight, varRight);
        } else {
            String varRight = sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix();
            log.info(String.format("Monitoring Join key %s %s %s", systemRight, tableRight, varRight));
            statRight = statistics.getStat(systemRight, tableRight, varRight);
        }
        if (statLeft == null || statRight == null) {

        try {

            Map<String, Integer> valDistLeft = statLeft.getValueDistribution();
            Map<String, Integer> valDistRight = statRight.getValueDistribution();

            int sumLeft = valDistLeft.values().stream().mapToInt(Integer::intValue).sum();
            int sumRight = valDistRight.values().stream().mapToInt(Integer::intValue).sum();

            Set<String> onlyLeft = new HashSet<>(valDistLeft.keySet());
            onlyLeft.removeAll(valDistRight.keySet());
            int sumOnlyLeft = onlyLeft.stream().mapToInt(valDistLeft::get).sum();

            Set<String> onlyRight = new HashSet<>(valDistRight.keySet());
            onlyRight.removeAll(valDistLeft.keySet());
            int sumOnlyRight = onlyRight.stream().mapToInt(valDistRight::get).sum();

            log.info(String.format("collected sumL %s, onlyL %s, sumR %s, onlyR %s", sumLeft, sumOnlyLeft, sumRight, sumOnlyRight));
            log.info(String.format("stat left %s", statLeft));
            log.info(String.format("stat right %s", statRight));
        } catch (Exception e) {

            log.error(e.getMessage() + (tableRight == null ? systemRight + " table ist null" : "" ) + " " + (tableLeft == null ? systemLeft + " table ist null " : "") + statistics.getUniversalStat().toString());
        }
        }else {
            log.info("stat not ready yet");
        }
    }

    public static List<Object> runQuery(String query) throws Exception {
        final Table postgresTable = new Table("postgresql", "pgdb", "random_data");
        final Table kafkaTable = new Table("kafka", "random_data_topic", "random_stream");
        log.info("Executing query {}", query);
        List<Object> output = new ArrayList<>();
        log.info("Joining on side postgres with join type regular join " + query);
        SqlQuerey sqlQuerey1 = new SqlQuerey(query);
        sqlQuerey1.setJoinSide(postgresTable);
        sqlQuerey1.setJoinType(JoinType.JOIN);
        mointor(sqlQuerey1);
        Object result1 = execute(sqlQuerey1, query);
        //PrintOutput.printResult(result1);
        output.add(result1);
        log.info("Joining on side postgres with join type semi join " + query);
        SqlQuerey sqlQuerey2 = new SqlQuerey(query);
        sqlQuerey2.setJoinSide(postgresTable);
        sqlQuerey2.setJoinType(JoinType.SEMIJOIN);
        mointor(sqlQuerey2);
        Object result2 = execute(sqlQuerey2, query);
        //PrintOutput.printResult(result2);
        output.add(result2);
        log.info("Joining on side kafka with join type regular join " + query);
        SqlQuerey sqlQuerey3 = new SqlQuerey(query);
        sqlQuerey3.setJoinSide(kafkaTable);
        sqlQuerey3.setJoinType(JoinType.JOIN);
        mointor(sqlQuerey3);
        Object result3 = execute(sqlQuerey3, query);
        //PrintOutput.printResult(result3);
        output.add(result3);
        log.info("Joining on side kafka with join type semi join " + query);
        SqlQuerey sqlQuerey4 = new SqlQuerey(query);
        sqlQuerey4.setJoinSide(kafkaTable);
        sqlQuerey4.setJoinType(JoinType.SEMIJOIN);
        mointor(sqlQuerey4);
        Object result4 = execute(sqlQuerey4, query);
        System.out.println("Output = " + result4);
        // PrintOutput.printResult(result4);
        output.add(result4);
        return output;
    }

    public static Object execute(SqlQuerey query, String trinoQuery) throws Exception {
        // Start both executions in parallel
        CompletableFuture<Object> delegationFuture = CompletableFuture.supplyAsync(() -> {
            long start = System.currentTimeMillis();
            try {
                Object res = delegationEngine.execute(query);
                long duration = System.currentTimeMillis() - start;
                log.info("delegationEngine execution took " + duration + " ms");
                return res;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        CompletableFuture<Object> trinoFuture = CompletableFuture.supplyAsync(() -> {
            long start = System.currentTimeMillis();
            try {
                Object res = TrinoContainerExecutor.execute(new SqlQuerey(trinoQuery.replace("pgdb", "public")));
                long duration = System.currentTimeMillis() - start;
                log.info("TrinoContainerExecutor execution took " + duration + " ms");
                return res;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        CompletableFuture.allOf(delegationFuture, trinoFuture).join();

        Object resultDelegation = delegationFuture.get();
        Object resultTrino = trinoFuture.get();
        log.info("Both executions completed.");
        if (resultDelegation != null) {
            PrintOutput.printResult(resultDelegation);
        } else {
            log.error("resultDelegation is null");
        }
        if (resultTrino != null) {
            PrintOutput.printResult(resultTrino);
        } else {
            log.error("resultTrino is null");
        }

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
            String restriction = "";
            if (lim == 0) {
                restriction = limit;
            } else if (lim == 1) {
                restriction = timeout;
            } else if (lim == 2) {
                restriction = limit + "\n" + timeout;
            }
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
                e.printStackTrace();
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
            }catch (InterruptedException e) {
                e.printStackTrace();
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
        SqlQuerey query = new SqlQuerey(sql);

        final Table postgresTable = new Table("postgresql", "pgdb", "random_data");
        final Table kafkaTable = new Table("kafka", "random_data_topic", "random_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.SEMIJOIN);
        //mointor(query);
        try {

            PrintOutput.printResult(delegationEngine.execute(query));
        }catch (Exception e) {
            e.printStackTrace();
        }
         */
        runExperiment();

    }
}
