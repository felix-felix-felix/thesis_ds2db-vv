CREATE TABLE postgres_table (
    id INT,
    name STRING,
    timestamp TIMESTAMP(3),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'streamdb',
    'schema-name' = 'public',
    'table-name' = 'your_table'
);

CREATE TABLE stream_table (
    stream_id INT,
    value STRING,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1'
);

SELECT s.*, p.*
FROM stream_table s
LEFT JOIN postgres_table p 
ON s.stream_id = p.id

