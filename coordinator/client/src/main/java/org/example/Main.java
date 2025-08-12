package org.example;


import org.example.connection.KafkaConsumer;
import org.example.connection.KsqlDBQueryExecutor;
import org.example.connection.PostgresQueryExecutor;
import org.example.connection.QueryExecutor;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.SqlQuerey;
import org.example.stat.KafkaStat;
import org.example.stat.PostgresStat;
import org.example.stat.UniversalStat;
import org.example.util.PrintOutput;
import org.example.util.TraficCaptures;

import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;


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
            String selectSql = "SELECT TUPLE_ID, BOOK_ID, LINE FROM book_stream EMIT CHANGES LIMIT 1;";
            try {
                Object out = executor.execute(selectSql);
                PrintOutput.printResult(out);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }
        } catch (ExecutionException e) {
            //throw new RuntimeException(e);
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
                "WHERE bs.book_id = bm.book_id\n" +
                "LIMIT 5;";

        SqlQuerey sqlQuerey = new SqlQuerey(createSql);
        System.out.println("SELECT :" + sqlQuerey.getSelect());
        System.out.println("FROM   :" +sqlQuerey.getFrom());
        System.out.println("WHERE  :" + sqlQuerey.getWhere());
        System.out.println("JOIN   :" +sqlQuerey.getJoin());

        Object resultObj = delegationEngine.execute(createSql);
        PrintOutput.printResult(resultObj);
        String sql = """
                SELECT bs.tuple_id,
                bs.book_id,
                bs.author,
                bs.title,
                bs.linenumber,
                bs.line,
                bm.genre,
                bm.published_year
                FROM kafka.book-stream-output-topic.book_stream AS bs,
                postgresql.pgdb.books_meta AS bm
                WHERE bs.book_id = bm.book_id
                TIMEOUT 50.0;""";

        //Object  resultObj2 = delegationEngine.execute(sql);
        //PrintOutput.printResult(resultObj2);
    }

    public static void main(String[] args) throws Exception {
        //kafka(universalStat);
        TraficCaptures.startCapture();
        KsqlDBQueryExecutor kafka_executor = new KsqlDBQueryExecutor("localhost", 8088);
        kafka_executor.connect();
        execKafka(kafka_executor);
        PostgresQueryExecutor postgres_executor = new PostgresQueryExecutor();
        initPostgresql(postgres_executor);
        joinKafkaPsql(kafka_executor, postgres_executor);
        kafka_executor.close();
        postgres_executor.close();
        TraficCaptures.stopCapture();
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
