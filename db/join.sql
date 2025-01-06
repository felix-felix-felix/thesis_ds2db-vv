SELECT 
    objs.id AS pg_id,
    objs.name AS pg_name,
    flink_stream.value AS flink_value
FROM 
    objs
JOIN 
    flink_stream
ON 
    objs.id = flink_stream.id;

