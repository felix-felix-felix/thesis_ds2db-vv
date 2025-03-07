SELECT 
    o.id AS pg_id,
    o.name AS pg_name,
    fs.value,
    fs.event_time
FROM objs o
FULL JOIN flink_stream fs
ON o.id = fs.stream_id
WHERE fs.event_time > NOW() - INTERVAL '1 minute';

