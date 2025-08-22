package org.example;


import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;
import org.example.connection.Executors.TrinoContainerExecutor;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.JoinType;
import org.example.sql.SqlQuerey;
import org.example.sql.Table;
import org.example.stat.Statistics;
import org.example.stat.collectors.ColumnStats;
import org.example.util.FileUtil;
import org.example.util.PrintOutput;

import java.sql.ResultSet;
import java.sql.SQLException;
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
    private static final Logger log = LoggerFactory.getLogger(Main.class);
    static StreamTopicTable streamTopicTable = new StreamTopicTable();
    static Executor executor = new Executor();
    static Statistics statistics = new Statistics(executor);
    static DelegationEngine delegationEngine = new DelegationEngine(executor);

    public static void initKafka() {
        String dropSql = "DROP STREAM IF EXISTS book_stream DELETE TOPIC;";
        try {
            //executor.execute(dropSql);
        }catch (Exception e) {
            e.printStackTrace();
        }
        String createSql = """
                CREATE STREAM book_stream (
                  tuple_id INTEGER,
                  book_id INTEGER,
                  author VARCHAR,
                  title VARCHAR,
                  linenumber INTEGER,
                  line VARCHAR,
                  timestamp VARCHAR
                ) WITH (
                  KAFKA_TOPIC='book_stream_output_topic',
                  VALUE_FORMAT='DELIMITED'
                );""";
        executor.execute("kafka", createSql);
        streamTopicTable.addTable("book_stream_output_topic", "book_stream");
        streamTopicTable.addTable("book_stream_output_topic", "book_stream", 0, "tuple_id");
        streamTopicTable.addTable("book_stream-output-topic", "book_stream", 1, "book_id");
        streamTopicTable.addTable("book_stream-output-topic", "book_stream", 2, "author");
        streamTopicTable.addTable("book_stream-output-topic", "book_stream", 3, "title");
        streamTopicTable.addTable("book_stream-output-topic", "book_stream", 4, "linenumber");
        streamTopicTable.addTable("book_stream-output-topic", "book_stream", 5, "line");
        streamTopicTable.addTable("book_stream-output-topic", "book_stream", 6, "timestamp");
        String selectSql = "SELECT TUPLE_ID, BOOK_ID, LINE FROM book_stream EMIT CHANGES LIMIT 1;";
        //Object out = executor.execute("kafka", selectSql);
        //PrintOutput.printResult(out);
    }
    public static void initPostgresql() {
       try (ResultSet rs = (ResultSet) executor.execute("postgres",
                "SELECT current_database(), current_schema(), inet_server_addr(), inet_server_port(), now()")) {
            while (rs.next()) {
                System.out.printf(
                        "%s %s %s %s %s %n",
                        rs.getString(1),  // current_database
                        rs.getString(2),  // current_schema
                        rs.getString(3),  // inet_server_addr
                        rs.getString(4),  // inet_server_port
                        rs.getString(5) // now()
                );
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

        executor.execute("postgres", "CREATE EXTENSION IF NOT EXISTS kafka_fdw;\n");
        executor.execute("postgres", "CREATE SERVER IF NOT EXISTS kafka_server\n" +
                "FOREIGN DATA WRAPPER kafka_fdw\n" +
                "OPTIONS (\n" +
                "    brokers 'kafka:29092'\n" +
                ");\n");
    }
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
        ColumnStats stat;
        String systemLeft = sqlQuerey.getJoin().getLeftSource().getSystem();
        String tableLeft = sqlQuerey.getJoin().getLeftSource().getName();
        if (sqlQuerey.getJoin().getLeftSource().isStream()) {
           Integer varLeft = streamTopicTable.getColumn(tableLeft, sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix());
            tableLeft = sqlQuerey.getJoin().getLeftSource().isStream() ? streamTopicTable.getTopic(tableLeft) : tableLeft;
            log.info("Monitorin Join key " + systemLeft + " " + tableLeft + " " + varLeft );
            stat = statistics.getStat(systemLeft, tableLeft, varLeft);
        } else {
            String varLeft = sqlQuerey.getJoin().getLeftVar().getNameWithoutPrefix();
            log.info("Monitorin Join key " + systemLeft + " " + tableLeft + " " + varLeft );
            stat = statistics.getStat(systemLeft, tableLeft, varLeft);
        }
        String systemRight = sqlQuerey.getJoin().getRightSource().getSystem();
        String tableRight = sqlQuerey.getJoin().getRightSource().getName();
        if (sqlQuerey.getJoin().getRightSource().isStream()) {
            Integer varRight = streamTopicTable.getColumn(tableRight, sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix());
            tableRight = sqlQuerey.getJoin().getRightSource().isStream() ? streamTopicTable.getTopic(tableRight) : tableRight;
            log.info(String.format("Monitoring Join key %s %s %d", systemRight, tableRight, varRight));
            stat = statistics.getStat(systemRight, tableRight, varRight);
        } else {
            String varRight = sqlQuerey.getJoin().getRightVar().getNameWithoutPrefix();
            log.info(String.format("Monitoring Join key %s %s %s", systemRight, tableRight, varRight));
            stat = statistics.getStat(systemRight, tableRight, varRight);
        }
        log.info(statistics.getUniversalStat().toString());
    }

    public static List<Object> runQuery(String query) throws Exception {
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        log.info("Executing query {}", query);
        List<Object> output = new ArrayList<>();
        log.info("Joining on side postgres with join type regular join");
        SqlQuerey sqlQuerey1 = new SqlQuerey(query);
        sqlQuerey1.setJoinSide(postgresTable);
        sqlQuerey1.setJoinType(JoinType.JOIN);
        mointor(sqlQuerey1);
        Object result1 = execute(sqlQuerey1, query);
        //PrintOutput.printResult(result1);
        output.add(result1);
        log.info("Joining on side postgres with join type semi join");
        SqlQuerey sqlQuerey2 = new SqlQuerey(query);
        sqlQuerey2.setJoinSide(postgresTable);
        sqlQuerey2.setJoinType(JoinType.SEMIJOIN);
        mointor(sqlQuerey2);
        Object result2 = execute(sqlQuerey2, query);
        //PrintOutput.printResult(result2);
        output.add(result2);
        log.info("Joining on side kafka with join type regular join");
        SqlQuerey sqlQuerey3 = new SqlQuerey(query);
        sqlQuerey3.setJoinSide(kafkaTable);
        sqlQuerey3.setJoinType(JoinType.JOIN);
        mointor(sqlQuerey3);
        Object result3 = execute(sqlQuerey3, query);
        //PrintOutput.printResult(result3);
        output.add(result3);
        log.info("Joining on side kafka with join type semi join");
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
                Object res = TrinoContainerExecutor.execute(trinoQuery.replace("pgdb", "public"));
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
        PrintOutput.printResult(resultDelegation);
        PrintOutput.printResult(resultTrino);

        return resultDelegation;
    }
    public static void runExperiment() {
        //TraficCaptures.startCapture();
        executor.connect();
        initKafka();
        initPostgresql();
        //receiveQuery(delegationEngine);
        //joinKafkaPsql(kafka_executor, postgres_executor)
        runTestScripts();

        statistics.close();
        executor.close();
        //TraficCaptures.stopCapture();

    }



    public static void main(String[] args) {
        /*
         */

        runExperiment();
    }
}
