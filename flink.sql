SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG my_catalog WITH (
    'type' = 'generic_in_memory'
);

USE CATALOG my_catalog;

CREATE DATABASE IF NOT EXISTS default_database;

USE default_database;


CREATE TABLE postgres_table (
    id INT,
    name STRING,
    `timestamp` TIMESTAMP(3)
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'pgdb',
    'schema-name' = 'public',
    'table-name' = 'objs',
    'decoding.plugin.name' = 'pgoutput'
);

CREATE TEMPORARY TABLE stream_table (
    stream_id INT,
    val STRING,
    `event_time` TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1'
);

CREATE TEMPORARY VIEW joined_view AS
SELECT s.*, p.name AS pg_name 
FROM stream_table s
LEFT JOIN postgres_table p 
ON s.stream_id = p.id;

