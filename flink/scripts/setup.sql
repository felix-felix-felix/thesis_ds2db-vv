SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'streaming';
CREATE CATALOG my_catalog WITH (
  'type' = 'generic_in_memory'
);
USE CATALOG my_catalog;

--CREATE CATALOG my_catalog WITH (
    --'type' = 'filesystem',
    --'default-database' = 'default_database',
    --'warehouse' = 'file:///tmp/flink_catalog/warehouse'
--);

CREATE CATALOG pg_catalog WITH(
    'type' = 'jdbc',
    'default-database' = 'pgdb',
    'username' = 'postgres',
    'password' = 'postgres',
    'base-url' = 'jdbc:postgresql://postgres:5432'
);


--USE pg_catalog.pgdb;
-- CREATE TABLE MyUserTable (
--    id INT,
 --   name STRING,
 --   `timestamp` TIMESTAMP(3),
--  PRIMARY KEY (id) NOT ENFORCED
-- ) ;


--USE CATALOG jdbc_catalog;


CREATE DATABASE IF NOT EXISTS default_database;
 USE default_database;
CREATE TABLE stream_table (
    stream_id INT,
    val STRING,
    `event_time` TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1',
    'fields.stream_id.kind' = 'sequence',
    'fields.stream_id.start' = '1',
    'fields.stream_id.end' = '1000',
    'fields.val.length' = '10'
);


--INSERT INTO pg_catalog.pgdb.stream_table (SELECT * FROM stream_table);
SELECT * FROM stream_table;

