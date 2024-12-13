SELECT 
    pg_table.id AS pg_id,
    pg_table.value AS pg_value,
    flink_stream.value AS flink_value
FROM 
    pg_table
JOIN 
    flink_stream
ON 
    pg_table.id = flink_stream.id;

