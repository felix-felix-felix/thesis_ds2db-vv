package org.example;

import org.example.connection.*;
import org.example.sql.*;

import java.sql.ResultSet;


public class Main {
    public static void main(String[] args) throws Exception {
        KafkaQueryExecutor kafkaExecutor = new KafkaQueryExecutor();
    String ansiSql = " SELECT * FROM ansi ";
    String kafkaSql = SqlDialectTranslator.translate(ansiSql, SqlDialectTranslator.Dialect.KAFKA);
    try {
        kafkaExecutor.connect();
        kafkaExecutor.execute(kafkaSql);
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
