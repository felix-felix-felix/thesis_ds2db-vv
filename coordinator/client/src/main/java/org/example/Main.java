package org.example;

import org.example.connection.*;
import org.example.connection.CalaciteKafkaQueryExecutor;
import org.example.sql.*;

import java.sql.ResultSet;


public class Main {
    public static void main(String[] args) throws Exception {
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
        /*
        PostgresQueryExecutor psql = new PostgresQueryExecutor();
        String ansiSql = "SELECT \"id\", \"name\" FROM \"objs\" WHERE \"value\" > 22";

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
        }
*/

    }
}
