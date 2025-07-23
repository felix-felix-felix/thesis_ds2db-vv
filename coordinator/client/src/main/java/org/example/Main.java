package org.example;

import org.example.connection.*;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.*;
import org.example.stat.*;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Stream;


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
        KafkaStat kafkaStat = new KafkaStat(universalStat, kafkaConsumer, Duration.ofSeconds(25), 1);
        List<Integer> positions = List.of(0, 1, 6);
        kafkaStat.collectStats("book-stream-output-topic", positions);
        System.out.println(universalStat.toString());
    }
    public static void execKafka(KsqlDBQueryExecutor executor) {
        String createSql = "CREATE STREAM book_stream (" +
                "  tuple_id INTEGER," +
                "book_id INTEGER," +
                "  author VARCHAR," +
                "  title VARCHAR," +
                "  linenumber INTEGER," +
                "  line VARCHAR  " +
                ") WITH (" +
                "  KAFKA_TOPIC='book-stream-output-topic'," +
                "  VALUE_FORMAT='JSON'" +
                ");";
        try {
            executor.execute(createSql);
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
        //String selectSql = "SELECT * FROM book_stream EMIT CHANGES LIMIT 10;";
        //try {
            //Object out = executor.execute(selectSql);
            //System.out.println(out);
        //} catch (ExecutionException e) {
            //throw new RuntimeException(e);
        //}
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
                "WHERE bs.book_id = bm.book_id\n " +
                "AND bs.linenumber > 2 AND bs.linenumber < 976";

        SqlQuerey sqlQuerey = new SqlQuerey(createSql);
        System.out.println("SELECT :" + sqlQuerey.getSelect());
        System.out.println("FROM   :" +sqlQuerey.getFrom());
        System.out.println("WHERE  :" + sqlQuerey.getWhere());
        System.out.println("JOIN   :" +sqlQuerey.getJoin());

        Map<String, Object> result =  delegationEngine.execute(createSql );
    }
    public static void main(String[] args) throws Exception {
        //UniversalStat universalStat = new UniversalStat();
        //psql(universalStat);
        //kafka(universalStat);
        KsqlDBQueryExecutor kafka_executor = new KsqlDBQueryExecutor("localhost", 8088);
        kafka_executor.connect();
        execKafka(kafka_executor);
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
