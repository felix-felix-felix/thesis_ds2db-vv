package org.example;


import io.confluent.ksql.api.client.*;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.example.connection.KafkaConsumer;
import org.example.connection.KsqlDBQueryExecutor;
import org.example.connection.PostgresQueryExecutor;
import org.example.connection.QueryExecutor;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.SqlQuerey;
import org.example.stat.KafkaStat;
import org.example.stat.PostgresStat;
import org.example.stat.UniversalStat;

import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;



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
    public static void psql(UniversalStat universalStat) throws SQLException {
        PostgresQueryExecutor psql = new PostgresQueryExecutor();
        PostgresStat pgStat = new PostgresStat(universalStat, psql);
        pgStat.collectStats("books_meta");
        System.out.println(universalStat.toString());
        /*
        String ansiSql = "SELECT * FROM \"books_meta\"";

        String postgresSql = SqlDialectTranslator.translate(ansiSql, SqlDialectTranslator.Dialect.POSTGRESQL);
        try {
            psql.connect();
            ResultSet rs = psql.query(postgresSql, true);
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            try {
                psql.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }*/
    }
    public static void kafka(UniversalStat universalStat) {
        KafkaConsumer kafkaConsumer = new KafkaConsumer("localhost:9092","book-stream-output-topic");
        kafkaConsumer.connect();
        List<Integer> positions = List.of(0);
                KafkaStat kafkaStat = new KafkaStat(universalStat, kafkaConsumer, Duration.ofSeconds(5), 1, "book-stream-output-topic", positions);
            int i = 0;
        while (true) {
            if (i == 20) {
            kafkaStat.monitorCol("book-stream-output-topic", 2);
            }
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            System.out.println("Universal stat "+ i +" : \n\n" + universalStat.toString());
            i++;
        }
    }
    public static void printResult(Object resultObj) {

        if (resultObj instanceof ResultSet result) {
            try {
                ResultSetMetaData metaData = result.getMetaData();
                int columnCount = metaData.getColumnCount();

                System.out.println("Result Columns:");
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = metaData.getColumnName(i);
                    String columnType = metaData.getColumnTypeName(i);
                    System.out.printf("  %s (%s)%n", columnName, columnType);
                }

                System.out.println("\nResult Data:");
                int rowCount = 0;
                while (result.next()) {
                    for (int i = 1; i <= columnCount; i++) {
                        String val = result.getString(i);
                        System.out.print(val != null ? val : "NULL");
                        if (i < columnCount) System.out.print(" | ");
                    }
                    System.out.println();
                    rowCount++;
                }

                System.out.println("\nTotal Rows: " + rowCount);

            } catch (Exception e) {
                System.err.println("Failed to read ResultSet: " + e.getMessage());
                e.printStackTrace();
            } finally {
                try {
                    result.close();
                } catch (Exception ignore) {
                }
            }

        } else if (resultObj instanceof BatchedQueryResult) {
            System.out.println("Result BatchedQueryResult:");
            BatchedQueryResult batchedQueryResult = (BatchedQueryResult) resultObj;
            try {
                List<Row> rows = batchedQueryResult.get();
                for (Row row : rows) {
                    System.out.println(row);
                }

            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

        } else {
            System.out.println("Unknown result type: " + resultObj.getClass().getName());
            System.out.println(resultObj);
        }

    }
    public static void execKafka(KsqlDBQueryExecutor executor) {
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
                  KAFKA_TOPIC='book-stream-output-topic',
                  VALUE_FORMAT='DELIMITED'
                );""";
        try {
            executor.execute(createSql);
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }

        String selectSql = "SELECT TUPLE_ID, BOOK_ID, LINE FROM book_stream EMIT CHANGES LIMIT 1;";
        try {
            Object out = executor.execute(selectSql);
            printResult(out);
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }
    public static void initPostgresql(PostgresQueryExecutor executor) {
        try {
            executor.connect();
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
        try {
            executor.execute("CREATE EXTENSION IF NOT EXISTS kafka_fdw;\n");
        }catch (SQLException e) {
            throw new RuntimeException(e);
        }
        try {
            executor.execute("CREATE SERVER IF NOT EXISTS kafka_server\n" +
                    "FOREIGN DATA WRAPPER kafka_fdw\n" +
                    "OPTIONS (\n" +
                    "    brokers 'kafka:29092'\n" +
                    ");\n");
        }catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
    public static void joinKafkaPsql(KsqlDBQueryExecutor kafka_executor, PostgresQueryExecutor postgres_executor) throws Exception {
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
                "FROM kafka.book-stream-output-topic.book_stream AS bs,\n" +
                "postgresql.pgdb.books_meta AS bm\n" +
                "WHERE bs.book_id = bm.book_id";

        SqlQuerey sqlQuerey = new SqlQuerey(createSql);
        System.out.println("SELECT :" + sqlQuerey.getSelect());
        System.out.println("FROM   :" +sqlQuerey.getFrom());
        System.out.println("WHERE  :" + sqlQuerey.getWhere());
        System.out.println("JOIN   :" +sqlQuerey.getJoin());

        Object resultObj = delegationEngine.execute(createSql);
        printResult(resultObj);
    }

    public static void main(String[] args) throws Exception {
        //kafka(universalStat);
        KsqlDBQueryExecutor kafka_executor = new KsqlDBQueryExecutor("localhost", 8088);
        kafka_executor.connect();
        //execKafka(kafka_executor);
        PostgresQueryExecutor postgres_executor = new PostgresQueryExecutor();
        initPostgresql(postgres_executor);
        joinKafkaPsql(kafka_executor, postgres_executor);


        /*
        KafkaConsumer kafkaConsumer = new KafkaConsumer("localhost:9092","book-stream-output-topic");
        kafkaConsumer.connect();
        List<Integer> positions = List.of(0, 1, 6);

        KafkaStat stat = new KafkaStat(kafkaConsumer, positions, Duration.ofSeconds(25), 1);
        int i = 0;
        while (i < 10) {
            List<Stat> stats = stat.collectStats();
            stats.forEach(s -> System.out.printf("%s = %d %s (%s)%n", s.getName(), s.getValue(), s.getUnit(), s.getDescription()));
            i++;
        }
        try {
            while (true) {
                Stream<List<String>> stream = kafkaConsumer.streamRecords(Duration.ofSeconds(2), positions);
                stream.forEach(row -> System.out.println("Received: " + row));
            }
        } finally {
            kafkaConsumer.close();
        }
        KsqlDBQueryExecutor kafkaExecutor = new KsqlDBQueryExecutor("localhost", 8088);
        CalaciteKafkaQueryExecutor ckqe = new CalaciteKafkaQueryExecutor("/home/felix/Documents/tuBerlin/hws24/ba/thesis_ds2db-vv/coordinator/client/src/main/java/org/example/conf/stream.json");
        String createSql = "CREATE STREAM book_stream (" +
                "book_id INTEGER," +
                "  author VARCHAR," +
                "  title VARCHAR," +
                "  linenumber INTEGER," +
                "  line VARCHAR  " +
                ") WITH (" +
                "  KAFKA_TOPIC='book-stream-output-topic'," +
                "  VALUE_FORMAT='JSON'" +
                ");";
        String selectSql = "SELECT * FROM book_stream EMIT CHANGES LIMIT 10;";
    try {
        kafkaExecutor.connect();
       // kafkaExecutor.execute(createSql);
        kafkaExecutor.execute("SHOW STREAMS;");
        String describeSql = "DESCRIBE BOOK_STREAM;";
        Object out = kafkaExecutor.execute(describeSql);
        System.out.println(out);

        //kafkaExecutor.execute(selectSql);
        ckqe.executeSelect(selectSql);
            System.out.println(out);
    } catch (Exception e) {
        e.printStackTrace();
    } finally {
        kafkaExecutor.close();
    }
*/

    }
}
