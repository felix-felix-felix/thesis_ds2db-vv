SET sql-client.execution.result-mode=TABLEAU;

CREATE TABLE postgres_table (
    id INT,
    name STRING,
    `timestamp` TIMESTAMP(3)
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'localhost',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'pgdb',
    'schema-name' = 'public',
    'table-name' = 'objs',
    'slot.name' = 'flink' 
);
SHOW TABLES;
SELECT id FROM postgres_table;
