package org.example.delegationEngine;


import org.example.connection.Executor;
import org.example.connection.Executors.TrinoContainerExecutor;
import org.example.sql.JoinType;
import org.example.sql.SqlQuerey;
import org.example.sql.Table;
import org.example.util.PrintOutput;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

public class TestDelegationEnigne {

    /*
    if a test fails check if the query contains non utf char. these are supported by my delegation engine but not by trino. replace char with '?' and rerun the query. should work then. or run it in trino container:
            docker exec -it trino trino
            trino> SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
            -> FROM postgresql.public.books_meta AS p,
            ->      kafka.book_stream_output_topic.book_stream AS k
            -> WHERE p.book_id = k.book_id
            -> AND p.genre = 'Historical Text'
            -> AND  p.genre = 'Historical Text' AND p.title  = 'The History of Herodotus ? Volume 1' AND k.linenumber = 9711 AND  k.timestamp = '2025-09-26T08:24:26.522845794Z';
            ->
            genre      |                title                | linenumber |           timestamp            |                                   line                                >
            -----------------+-------------------------------------+------------+--------------------------------+----------------------------------------------------------------------->
            Historical Text | The History of Herodotus <E2><80><94> Volume 1 |       9711 | 2025-09-26T08:24:26.522845794Z | 78. Now the Magians happened both of them to be there withi>
            (1 row)

Query 20250926_082509_00008_acq58, FINISHED, 1 node


    sometimes test fail because trino hasnt load all records yet, rerun failed queries manually to be sure thez fail
     */

    static Executor executor = new Executor();

    static DelegationEngine delegationEngine = new DelegationEngine();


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
         //streamTopicTable.addTable("book_stream_output_topic", "book_stream");
         //streamTopicTable.addTable("book_stream_output_topic", "book_stream", 0, "tuple_id");
         //streamTopicTable.addTable("book_stream-output-topic", "book_stream", 1, "book_id");
         //streamTopicTable.addTable("book_stream-output-topic", "book_stream", 2, "author");
         //streamTopicTable.addTable("book_stream-output-topic", "book_stream", 3, "title");
         //streamTopicTable.addTable("book_stream-output-topic", "book_stream", 4, "linenumber");
         //streamTopicTable.addTable("book_stream-output-topic", "book_stream", 5, "line");
         //streamTopicTable.addTable("book_stream-output-topic", "book_stream", 6, "timestamp");
        String selectSql = "SELECT TUPLE_ID, BOOK_ID, LINE FROM book_stream EMIT CHANGES LIMIT 1;";
        //Object out = executor.execute("kafka", selectSql);
        //PrintOutput.printResult(out);
    }
    public static void initPostgresql() {

        /*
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
*/
        executor.execute("postgres", "CREATE EXTENSION IF NOT EXISTS kafka_fdw;\n");
        executor.execute("postgres", "CREATE SERVER IF NOT EXISTS kafka_server\n" +
                "FOREIGN DATA WRAPPER kafka_fdw\n" +
                "OPTIONS (\n" +
                "    brokers 'kafka:29092'\n" +
                ");\n");
    }


    @Test
    public void testSimpleQueryPOstgres() throws Exception {
        executor.getKsqlDBQueryExecutor().putProperties("auto.offset.reset", "earliest");
        String sql = """
    SELECT k.linenumber
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.:-TZ]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            Object trinoResult =  TrinoContainerExecutor.execute(String.format("""
                    SELECT k.linenumber
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND (p.published_year < 0
OR p.published_year > 1900)
AND  k.linenumber = %s
""", resultSplit.get(0)));
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = (List<String>) trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testSimpleQueryMultiColPOstgres() throws Exception {

        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
          }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                trinoResult =  TrinoContainerExecutor.execute(String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND (p.published_year < 0
OR p.published_year > 1900)
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?"));
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testSimpleQueryMultiColPOstgresSemiJoin() throws Exception {

        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        query1.setJoinType(JoinType.SEMIJOIN);
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                trinoResult =  TrinoContainerExecutor.execute(String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND (p.published_year < 0
OR p.published_year > 1900)
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?"));
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testSimpleQueryMultiColKafka() throws Exception {
        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                trinoResult =  TrinoContainerExecutor.execute(String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND (p.published_year < 0
OR p.published_year > 1900)
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)));
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testQueryMultiColPostgresJoinA() throws Exception {
        String sql = """
    SELECT k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testQueryMultiColPostgresJoinB() throws Exception {
        String sql = """
    SELECT p.genre, p.title, p.published_year
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, p.published_year
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }
    @Test
    public void testQueryMultiColPostgresJoinC() throws Exception {
        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text'
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }

    @Test
    public void testQueryMultiColPostgresSemiJoinA() throws Exception {
        String sql = """
    SELECT k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT k.timestamp, k.line, k.timestamp
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testQueryMultiColPostgresSemiJoinB() throws Exception {
        String sql = """
    SELECT p.genre, p.title, p.published_year
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, p.published_year
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }
    @Test
    public void testQueryMultiColPostgresSemiJoinC() throws Exception {
        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text' 
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(postgresTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text' 
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testQueryMultiColKafkaJoinA() throws Exception {
        String sql = """
    SELECT k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT k.timestamp, k.line, k.timestamp
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testQueryMultiColKafkaJoinB() throws Exception {
        String sql = """
    SELECT p.genre, p.title, p.published_year
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, p.published_year
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }
    @Test
    public void testQueryMultiColKafkaJoinC() throws Exception {
        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text'
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.JOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }

    @Test
    public void testQueryMultiColKafkaSemiJoinA() throws Exception {
        String sql = """
    SELECT k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.author = 'Fyodor Dostoyevsky'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }


    @Test
    public void testQueryMultiColKafkaSemiJoinB() throws Exception {
        String sql = """
    SELECT p.genre, p.title, p.published_year
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, p.published_year
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.book_id = 2
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }
    @Test
    public void testQueryMultiColKafkaSemiJoinC() throws Exception {
        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text' 
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.genre = 'Historical Text'
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }

    @Test
    public void testSimpleQueryMultiColKafkaSemiJoin() throws Exception {
        String sql = """
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.pgdb.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND p.published_year < 0
OR p.published_year > 1900
LIMIT 20
    """;
        initPostgresql();
        initKafka();
        SqlQuerey query = new SqlQuerey(sql);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        query.setJoinSide(kafkaTable);
        query.setJoinType(JoinType.SEMIJOIN);
        SqlQuerey query1 = delegationEngine.executeSubqueries(query).join();
        Object result = delegationEngine.execute(query1);
        List<String> results = List.of(PrintOutput.toStringResult(result).split("\n"));
        PrintOutput.printResult(results);
        for (String item : results) {
            if ( item.contains("Result List len")) {
                continue;
            }
            List<String> resultSplit = List.of(item.split("\\|"));
            List<String> finalResultSplit = resultSplit;
            if(resultSplit.size() < 5){
                continue;
            }
            resultSplit = resultSplit.stream()
                    .map(String::trim)
                    .map(s-> {
                        if (s.matches("[0-9.]+")){
                            return s;
                        } else {
                            return "'" + s + "'";
                        }
                    }).collect(Collectors.toList());
            List<String> trinoResult;
            String trinoQuery = String.format("""
    SELECT p.genre, p.title, k.linenumber, k.timestamp, k.line
FROM postgresql.public.books_meta AS p,
     kafka.book_stream_output_topic.book_stream AS k
WHERE p.book_id = k.book_id
AND (p.published_year < 0
OR p.published_year > 1900)
AND  p.genre = %s AND p.title  = %s AND k.linenumber = %s AND  k.timestamp = %s;
""", resultSplit.get(0), resultSplit.get(1), resultSplit.get(2), resultSplit.get(3)).replace("’","?");
            if (finalResultSplit.get(4).trim().equals("NULL")) {
                continue;
            } else {
                System.out.println("trino query" +trinoQuery);
                trinoResult =  TrinoContainerExecutor.execute(trinoQuery);
            }
            PrintOutput.printResult(trinoResult);
            List<String> trinoResultList = trinoResult;
            assertTrue(!trinoResultList.isEmpty());
            System.out.println("final result split" + finalResultSplit);
            System.out.println("trino result list" + trinoResultList);
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(0).trim())) || (finalResultSplit.get(0).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(1).trim())) || (finalResultSplit.get(1).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(2).trim())) || (finalResultSplit.get(2).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(3).trim())) || (finalResultSplit.get(3).contains(s))).anyMatch(Boolean::booleanValue));
            assertTrue(trinoResultList.stream().map(s -> s.contains((finalResultSplit.get(4).trim())) || (finalResultSplit.get(4).contains(s))).anyMatch(Boolean::booleanValue));
        }
    }
}