package org.example.util;

import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Random;

public class InitUtil {
    private static Executor executor;
    private static StreamTopicTable streamTopicTable;

    public InitUtil(Executor executor, StreamTopicTable streamTopicTable) {
        this.executor = executor;
        this.streamTopicTable = streamTopicTable;
    }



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
    public static void initKafkaRandomStream() {
        String createSql = """
                CREATE STREAM random_stream (
                  timestamp VARCHAR,
                  dist VARCHAR,
                  key INTEGER,
                  data VARCHAR,
                  cond1 INTEGER,
                  cond2 INTEGER,
                  cond3 INTEGER,
                  cond4 INTEGER
                ) WITH (
                  KAFKA_TOPIC='random_data_topic',
                  VALUE_FORMAT='DELIMITED'
                );""";
        try {
            executor.execute("kafka", createSql);
        }catch (Exception e) {
            e.printStackTrace();
        }
        streamTopicTable.addTable("random_data_topic", "random_stream");
        streamTopicTable.addTable("random_data_topic", "random_stream", 0, "timestamp");
        streamTopicTable.addTable("random_data_topic", "random_stream", 1, "dist");
        streamTopicTable.addTable("random_data_topic", "random_stream", 2, "key");
        streamTopicTable.addTable("random_data_topic", "random_stream", 3, "data");
        streamTopicTable.addTable("random_data_topic", "random_stream", 4, "a");
        streamTopicTable.addTable("random_data_topic", "random_stream", 5, "b");
        streamTopicTable.addTable("random_data_topic", "random_stream", 6, "c");
        streamTopicTable.addTable("random_data_topic", "random_stream", 7, "d");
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

    public static void initPostgresqlRandomData() {
       executor.execute("postgres", "CREATE EXTENSION IF NOT EXISTS kafka_fdw;\n");
        executor.execute("postgres", "CREATE SERVER IF NOT EXISTS kafka_server\n" +
                "FOREIGN DATA WRAPPER kafka_fdw\n" +
                "OPTIONS (\n" +
                "    brokers 'kafka:29092'\n" +
                ");\n");
        executor.execute("postgres", "DROP TABLE IF EXISTS random_data;");
      executor.execute("postgres", """
              CREATE TABLE random_data (
              id SERIAL PRIMARY KEY,
              date TIMESTAMP NOT NULL,
              data VARCHAR,
              cond1 INTEGER,
              cond2 INTEGER,
              cond3 INTEGER,
              cond4 INTEGER);""");


        Random rnd = new Random(42);
        String insert = String.format(
                "INSERT INTO random_data(date, data, cond1, cond2, cond3, cond4) VALUES "
        );
        for (int i = 1; i <= 1000; i++) {
            long millis = System.currentTimeMillis() - (long) rnd.nextInt(3650) * 24 * 60 * 60 * 1000L;
            Timestamp ts = new Timestamp(millis);

            int strLen = 5 + rnd.nextInt(16);
            StringBuilder sb = new StringBuilder();
            for (int j = 0; j < strLen; j++) {
                sb.append((char) ('a' + rnd.nextInt(26)));
            }
            String randomStr = sb.toString();

            int c1 = rnd.nextInt(2);
            int c2 = rnd.nextInt(2);
            int c3 = rnd.nextInt(2);
            int c4 = rnd.nextInt(2);

            insert += String.format(
                    "\n ('%s', '%s', %d, %d, %d, %d),",
                    ts.toString(), randomStr, c1, c2, c3, c4
            );
        }
        insert = insert.substring(0, insert.length() - 1) + ";";
        executor.execute("postgres", insert);


    }
}
