\c pgdb;
DROP TABLE IF EXISTS objs;
CREATE TABLE objs (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50)
);
INSERT INTO objs (name) VALUES
('A'),
('B');

ALTER SYSTEM SET wal_level = logical;
ALTER TABLE public.objs REPLICA IDENTITY FULL;

-- In db/setup.sql
CREATE EXTENSION IF NOT EXISTS jdbc_fdw;

DROP SERVER IF EXISTS flink_server CASCADE;

CREATE SERVER flink_serverrr
FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
    drivername 'org.apache.flink.table.jdbc.FlinkDriver',
    --url 'jdbc:flink://172.20.0.5:8083/my_catalog.default_database',
    url 'jdbc:flink://sql-gateway:8083/v1',
    --url 'jdbc:flink://sql-gateway:8083/my_catalog.default_database',
    --jarfile '/usr/lib/postgresql/flink-sql-jdbc-driver-bundle-1.19.0.jar'
    --debug 'true'
    jarfile '/usr/lib/postgresql/flink-sql-jdbc-driver-bundle-1.19.0.jar:/usr/lib/postgresql/slf4j-api-1.7.36.jar'
);
CREATE SERVER flink_server
FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
    drivername 'org.apache.flink.table.jdbc.FlinkDriver',
    --url 'jdbc:flink://flink-jobmanager:8083',
    url 'jdbc:flink://sql-gateway:8083/v1',
    jarfile '/usr/lib/postgresql/flink-jdbc-all-1.0-SNAPSHOT-jar-with-dependencies.jar',
    options '-Djava.class.path=/usr/lib/postgresql/*'
);

CREATE USER MAPPING FOR postgres
SERVER flink_server
OPTIONS (
    user 'default',
    password ''
);

--CREATE USER MAPPING FOR postgres
--SERVER flink_server
--OPTIONS (
--    user 'Felix',
--    password 'Password'
--);

CREATE FOREIGN TABLE flink_stream (
    stream_id INTEGER,
    val VARCHAR,
    event_time TIMESTAMP
) SERVER flink_server 
OPTIONS (
    schema_name 'my_catalog.default_database',
    table_name 'stream_table'
);
SELECT * FROM flink_stream LIMIT 5;

