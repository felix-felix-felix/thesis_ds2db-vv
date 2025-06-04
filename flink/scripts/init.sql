SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG my_catalog WITH (
    'type' = 'generic_in_memory'
);

--CREATE CATALOG my_hive WITH (
    --'type' = 'hive',
    --'hive-conf-dir' = '/opt/hive/conf',
    --'default-database' = 'default',
    --'hive-version' = '3.1.3'
--);

USE CATALOG my_catalog;

--USE CATALOG my_hive;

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

SELECT * FROM stream_table;
