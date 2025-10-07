package org.example;


import org.example.conf.Config;
import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;
import org.example.connection.Executors.TrinoContainerExecutor;
import org.example.decisionModule.DecisionModule;
import org.example.delegationEngine.DelegationEngine;
import org.example.queryGenerator.RandomQuery;
import org.example.queryGenerator.TPCHQuery;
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
    static Executor executor = new Executor();
    static InitUtil initUtil = new InitUtil(executor);
    static Statistics statistics = new Statistics(executor);
    static DecisionModule decisionModule = new DecisionModule(statistics);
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

    public static void runTestScripts() {
        for (int i = 0; i < 10; i++) {
            log.info("Starting experiment" + i);
            try {
                String path = config.isInIdea() ? "/home/felix/Documents/tuBerlin/hws24/ba/thesis_ds2db-vv/client/client/src/main/java/org/example/delegationEngine/testQueries/queries.sql" : "/scripts/queries.sql";
                String scriptsTxt =  FileUtil.fileToString(path);
                List<String> scripts = new ArrayList<>();
                scripts = List.of(scriptsTxt.split(";"));
                scripts = scripts.subList(0, scripts.size() - 1);
                int j = 1;
                for (String script : scripts) {
                    log.info("Running script " + j + " " + script);
                    Object resultObjs;
                    try {
                        SqlQuerey sqlQuery = new SqlQuerey(script);
                        try {
                            resultObjs = execute(sqlQuery);
                            PrintOutput.printResult(resultObjs);
                        } catch (Exception e) {
                            log.error(e.getMessage());
                        }
                    }catch (Exception e) {
                        log.error(e.getMessage());
                    }
                    j += 1;
                }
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
                try {
                    Object res = execute(sqlQuerey);
                    PrintOutput.printResult(res);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            } catch (Exception e) {
                System.out.println(e.getMessage());
                continue;
            }
        }
        scanner.close();
    }

    public static Object execute(SqlQuerey query) throws Exception {
        return execute(query, query.toStringTrino());
    }
    public static Object execute(SqlQuerey query, String trinoQuery) throws Exception {
        // Start both executions in parallel
        SqlQuerey finalQuery = query;
        CompletableFuture<Object> delegationFuture = CompletableFuture.supplyAsync(() -> {
            long start = System.currentTimeMillis();
            try {
                // execute parrallel subqueries and collect stat
                CompletableFuture<List<Pair<Table, CompletableFuture<String>>>> queryFuture =
                        CompletableFuture.supplyAsync(() -> delegationEngine.executeSubqueries(finalQuery));

                CompletableFuture<Pair<Table, JoinType>> decisionFuture =
                        CompletableFuture.supplyAsync(() -> decisionModule.decide(finalQuery));

                return CompletableFuture.allOf(queryFuture, decisionFuture)
                        .thenApply(v -> {
                            List<Pair<Table, CompletableFuture<String>>> subqueries = queryFuture.join();
                            Pair<Table, JoinType> decision = decisionFuture.join();
                            finalQuery.setJoinSide(decision.getFirst());
                            finalQuery.setJoinType(decision.getSecond());
                            log.info("Joining on side {} with join type {} {}", decision.getFirst().getSystem(), decision.getSecond(), query.toString());

                            CompletableFuture<Void> allNamesFuture = CompletableFuture.allOf(
                                    subqueries.stream().map(Pair::getSecond).toArray(CompletableFuture[]::new)
                            );
                            log.info("All subqueries completed in {} ms", System.currentTimeMillis() - start);
                            return allNamesFuture.thenApply(x -> {
                                subqueries.forEach(p -> {
                                    String name = p.getSecond().join();
                                    finalQuery.replaceTableName(p.getFirst(), name);
                                });


                                try {
                                    Object res = delegationEngine.execute(query);
                                    long duration = System.currentTimeMillis() - start;
                                    log.info("delegationEngine execution took {} ms", duration);
                                    PrintOutput.logResultSize("client", res);
                                    return res;
                                } catch (Exception e) {
                                    log.error("Delegation execution failed", e);
                                    return null;
                                }
                            });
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
                PrintOutput.logResultSize("trino", res);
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

    public static void runQueries() {


    public static void execut4way(String query) throws Exception {
        final Table postgresTable = new Table("postgresql", "pgdb", "random_data");
        final Table kafkaTable = new Table("kafka", "random_data_topic", "random_stream");
        log.info("Executing query {}", query);
        List<Object> output = new ArrayList<>();
        log.info("Joining on side postgres with join type regular join " + query);
        long start1 = System.currentTimeMillis();
        SqlQuerey sqlQuerey1 = new SqlQuerey(query);
        DecisionModule.decide(sqlQuerey1);
        sqlQuerey1.setJoinSide(postgresTable);
        sqlQuerey1.setJoinType(JoinType.JOIN);
        SqlQuerey sqlQuerey11 = delegationEngine.executeSubqueries1(sqlQuerey1).join();
        Object result1 = delegationEngine.execute(sqlQuerey11);
        //PrintOutput.printResult(result1);
        log.info("execution time {} ms", System.currentTimeMillis() - start1);
        PrintOutput.logResultSize("postgresjoin", result1);
        log.info("Joining on side postgres with join type semi join " + query);
        long start2 = System.currentTimeMillis();
        SqlQuerey sqlQuerey2 = new SqlQuerey(query);
        DecisionModule.decide(sqlQuerey2);
        sqlQuerey2.setJoinSide(postgresTable);
        sqlQuerey2.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey sqlQuerey21 = delegationEngine.executeSubqueries1(sqlQuerey2).join();
        Object result2 = delegationEngine.execute(sqlQuerey21);
        //PrintOutput.printResult(result2);
        log.info("execution time {} ms", System.currentTimeMillis() - start2);
        PrintOutput.logResultSize("postgressemijoin", result2);
        log.info("Joining on side kafka with join type regular join " + query);
        long start3 = System.currentTimeMillis();
        SqlQuerey sqlQuerey3 = new SqlQuerey(query);
        DecisionModule.decide(sqlQuerey3);
        sqlQuerey3.setJoinSide(kafkaTable);
        sqlQuerey3.setJoinType(JoinType.JOIN);
        SqlQuerey sqlQuerey31 = delegationEngine.executeSubqueries1(sqlQuerey3).join();
        Object result3 = delegationEngine.execute(sqlQuerey31);
        log.info("execution time {} ms", System.currentTimeMillis() - start3);
        PrintOutput.logResultSize("kafkajoin", result3);
        //PrintOutput.printResult(result3);
        output.add(result3);
        log.info("Joining on side kafka with join type semi join " + query);
        long start4 = System.currentTimeMillis();
        SqlQuerey sqlQuerey4 = new SqlQuerey(query);
        DecisionModule.decide(sqlQuerey4);
        sqlQuerey4.setJoinSide(kafkaTable);
        sqlQuerey4.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey sqlQuerey41 = delegationEngine.executeSubqueries1(sqlQuerey4).join();
        Object result4 = delegationEngine.execute(sqlQuerey41);
        log.info("execution time {} ms", System.currentTimeMillis() - start4);
        PrintOutput.logResultSize("kafkasemijoin", result4);
        // PrintOutput.printResult(result4);
    }

    public static void runQueries() {
        Duration duration = Duration.ofHours(4);
        TPCHQuery tpchQuery = new TPCHQuery(42);
        //duration = Duration.ofMinutes(20);
        long startTime = System.currentTimeMillis();
        int i = 0;
        while (startTime + duration.toMillis() > System.currentTimeMillis()) {
            String query = queryGenerator.genQuery();
            String query = tpchQuery.genQuery();
            try {
                 execut4way(query);
                Object objects = execute(new SqlQuerey(query), query);
                PrintOutput.printResult(objects);
            } catch (Exception e) {
                log.error(e.getMessage());
            }
            if (i % 100 == 0) {
                InitUtil.insertRandomData(i);
                Object out = executor.execute("postgresql", "SELECT COUNT(*) FROM random_data");
                String outstr = PrintOutput.toStringResult(out);
                log.info("table size {}", outstr.length());
            }
            i++;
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
        InitUtil.initPostgresqlRandomData();
        InitUtil.initKafkaRandomStream();
        executor.connect();

        //receiveQuery(delegationEngine);
        //joinKafkaPsql(kafka_executor, postgres_executor)
        runQueries();
        //runTestScripts();


        statistics.close();
        executor.close();
        TraficCaptures.stopCapture();
    }



    public static void main(String[] args) {

        /*
       // InitUtil.initKafkaTPCH();
        //InitUtil.initPostgresqlTPCH();
        InitUtil.initKafka();
        InitUtil.initPostgresql();
        statistics.close();

        String sql = """
                SELECT p.id, k.cond2, p.cond2 FROM postgresql.pgdb.random_data AS p, kafka.random_data_topic.random_stream AS k WHERE k.key = p.id AND k.cond2 = p.cond1 AND k.cond1 = p.cond4 AND k.cond2 = p.cond2 AND k.cond1 = 0 AND k.cond1 = 1 LIMIT 264 TIMEOUT 12.55197""";
        sql = """
               SELECT l.l_orderkey, l.l_quantity, o.o_totalprice
FROM postgresql.pgdb.lineitem AS l
         JOIN kafka.orders_topic.orders AS o ON l.l_orderkey = o.o_orderkey
    LIMIT 500;
                """;
        sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
LIMIT 20
    """;
        SqlQuerey query = new SqlQuerey(sql);
        System.out.println(query);
        Table postgresTable = new Table("postgresql", "pgdb", "lineitem");
        Table kafkaTable = new Table("kafka", "orders_topic", "orders");
        postgresTable = new Table("postgresql", "pgdb", "books_meta");
        kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries1(query).join();
        try {
            Object res = delegationEngine.execute(query1);
            PrintOutput.logResultSize("client", res);
            PrintOutput.printResult(res);
        }catch (Exception e) {
            e.printStackTrace();
        }
*/
        //runTestScripts();
      runExperiment();

    }
}
