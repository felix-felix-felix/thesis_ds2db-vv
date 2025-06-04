CREATE EXTENSION jdbc_fdw;

CREATE SERVER hive_jdbc_server FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
    drivername 'org.apache.hive.jdbc.HiveDriver',
    url 'jdbc:hive2://hiveserver2:10000/default_database',
    jarfile '/usr/lib/postgresql/flink-jdbc-all-1.0-SNAPSHOT-jar-with-dependencies.jar'
);

CREATE USER MAPPING FOR postgres SERVER hive_jdbc_server
OPTIONS (username 'hive', password 'hive');

CREATE FOREIGN TABLE stream_table (
    stream_id INT,
    val TEXT,
    event_time TIMESTAMP
) SERVER hive_jdbc_server;

SELECT * FROM stream_table;

