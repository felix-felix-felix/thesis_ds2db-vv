SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG pg_catalog WITH(
    'type' = 'jdbc',
    'default-database' = 'pgdb',
    'username' = 'postgres',
    'password' = 'postgres',
    'base-url' = 'jdbc:postgresql://postgres:5432'
);

SELECT * FROM pg_catalog.pgdb.objs;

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

SELECT * 
FROM pg_catalog.pgdb.objs, stream_table
WHERE pg_catalog.pgdb.objs.id = stream_table.stream_id;
