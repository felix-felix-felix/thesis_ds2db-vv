package org.example.util;

import org.example.conf.Config;
import org.example.conf.StreamTopicTable;
import org.example.connection.Executor;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

public class InitUtil {
    private static Executor executor;
    private static final StreamTopicTable streamTopicTable = StreamTopicTable.getInstance();
    static Config config = new Config();

    public InitUtil(Executor executor) {
        this.executor = executor;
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
        streamTopicTable.addTable("random_data_topic", "random_stream", 4, "cond1");
        streamTopicTable.addTable("random_data_topic", "random_stream", 5, "cond2");
        streamTopicTable.addTable("random_data_topic", "random_stream", 6, "cond3");
        streamTopicTable.addTable("random_data_topic", "random_stream", 7, "cond4");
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

        insertRandomData(42);
    }
    public static void insertRandomData(int seed) {
    Random rnd = new Random(seed);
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
    public static void initPostgresqlTPCH() {
        List<String> queries = new ArrayList<>();
        queries.add("""
                CREATE EXTENSION IF NOT EXISTS kafka_fdw;""");
        queries.add("""
                CREATE SERVER IF NOT EXISTS kafka_server
                FOREIGN DATA WRAPPER kafka_fdw
                 OPTIONS (
                    brokers 'kafka:29092'
                );
                """);
        queries.add("""
                DROP TABLE IF EXISTS LINEITEM CASCADE;""");
        queries.add("""
                DROP TABLE IF EXISTS CUSTOMER CASCADE;""");
        queries.add("""
                CREATE TABLE CUSTOMER (
                    C_CUSTKEY      INTEGER PRIMARY KEY,
                    C_NAME         VARCHAR(25),
                    C_ADDRESS      VARCHAR(40),
                    C_NATIONKEY    INTEGER,
                    C_PHONE        CHAR(15),
                    C_ACCTBAL      DECIMAL(15,2),
                    C_MKTSEGMENT   CHAR(10),
                    C_COMMENT      VARCHAR(117)
                );""");
        queries.add("""
                CREATE TABLE LINEITEM (
                    L_ORDERKEY     INTEGER,
                    L_PARTKEY      INTEGER,
                    L_SUPPKEY      INTEGER,
                    L_LINENUMBER   INTEGER,
                    L_QUANTITY     DECIMAL(15,2),
                    L_EXTENDEDPRICE DECIMAL(15,2),
                    L_DISCOUNT     DECIMAL(15,2),
                    L_TAX          DECIMAL(15,2),
                    L_RETURNFLAG   CHAR(1),
                    L_LINESTATUS   CHAR(1),
                    L_SHIPDATE     DATE,
                    L_COMMITDATE   DATE,
                    L_RECEIPTDATE  DATE,
                    L_SHIPINSTRUCT CHAR(25),
                    L_SHIPMODE     CHAR(10),
                    L_COMMENT      VARCHAR(44),
                    PRIMARY KEY (L_ORDERKEY, L_LINENUMBER)
                );""");
        if (config.isInIdea()){

            queries.add("""
                COPY CUSTOMER FROM '/tmp/data/customer_cleaned.tbl'
                WITH (FORMAT csv, DELIMITER '|', NULL '', HEADER false);""");
            queries.add("""
                COPY LINEITEM FROM '/tmp/data/lineitem_cleaned.tbl'
                WITH (FORMAT csv, DELIMITER '|', NULL '', HEADER false);""");
        } else {
            queries.add("""
                COPY CUSTOMER FROM '/tmp/data/customer_cleaned.tbl'
                WITH (FORMAT csv, DELIMITER '|', NULL '', HEADER false);""");
            queries.add("""
                COPY LINEITEM FROM '/tmp/data/lineitem_cleaned.tbl'
                WITH (FORMAT csv, DELIMITER '|', NULL '', HEADER false);""");
        }
        for (String query : queries) {
            executor.execute("postgres", query);
        }
    }
    public static void initKafkaTPCH() {
        List<String> queries = new ArrayList<>();
        queries.add("""
                DROP STREAM IF EXISTS ORDERS;""");
        queries.add("""
                CREATE STREAM ORDERS (
                    O_ORDERKEY      INTEGER KEY,
                    O_CUSTKEY       INTEGER,
                    O_ORDERSTATUS   VARCHAR,
                    O_TOTALPRICE    DOUBLE,
                    O_ORDERDATE     VARCHAR,
                    O_ORDERPRIORITY VARCHAR,
                    O_CLERK         VARCHAR,
                    O_SHIPPRIORITY  INTEGER,
                    O_COMMENT       VARCHAR,
                    TS              BIGINT
                ) WITH (
                    KAFKA_TOPIC = 'orders_topic',
                    VALUE_FORMAT = 'DELIMITED'
                );
                
                """);
        for (String query : queries) {
            executor.execute("kafka", query);
        }
        streamTopicTable.addTable("orders_topic", "orders");

        streamTopicTable.addTable("orders_topic", "orders", 0, "O_ORDERKEY");
        streamTopicTable.addTable("orders_topic", "orders", 1, "O_CUSTKEY");
        streamTopicTable.addTable("orders_topic", "orders", 2, "O_ORDERSTATUS");
        streamTopicTable.addTable("orders_topic", "orders", 3, "O_TOTALPRICE");
        streamTopicTable.addTable("orders_topic", "orders", 4, "O_ORDERDATE");
        streamTopicTable.addTable("orders_topic", "orders", 5, "O_ORDERPRIORITY");
        streamTopicTable.addTable("orders_topic", "orders", 6, "O_CLERK");
        streamTopicTable.addTable("orders_topic", "orders", 7, "O_SHIPPRIORITY");
        streamTopicTable.addTable("orders_topic", "orders", 8, "O_COMMENT");
        streamTopicTable.addTable("orders_topic", "orders", 9, "timestamp");
        streamTopicTable.addTable("orders_topic", "orders", 0, "o_orderkey");
        streamTopicTable.addTable("orders_topic", "orders", 1, "o_custkey");
        streamTopicTable.addTable("orders_topic", "orders", 2, "o_orderstatus");
        streamTopicTable.addTable("orders_topic", "orders", 3, "o_totalprice");
        streamTopicTable.addTable("orders_topic", "orders", 4, "o_orderdate");
        streamTopicTable.addTable("orders_topic", "orders", 5, "o_orderpriority");
        streamTopicTable.addTable("orders_topic", "orders", 6, "o_clerk");
        streamTopicTable.addTable("orders_topic", "orders", 7, "o_shippriority");
        streamTopicTable.addTable("orders_topic", "orders", 8, "o_comment");
        streamTopicTable.addTable("orders_topic", "orders", 9, "timestamp");
    }
}
