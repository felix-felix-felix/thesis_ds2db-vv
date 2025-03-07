SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG my_catalog WITH (
    'type' = 'generic_in_memory'
);

USE CATALOG my_catalog;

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


SELECT * FROM stream_table LIMIT 5;

