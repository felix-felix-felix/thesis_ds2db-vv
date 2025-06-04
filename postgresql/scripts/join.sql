CREATE EXTENSION multicorn;

DROP SERVER IF EXISTS flink_server CASCADE;

CREATE SERVER flink_server
FOREIGN DATA WRAPPER multicorn
OPTIONS (
  wrapper 'flink_fdw.FlinkSQLFDW',
  gateway_url 'http://sql-client:8083/',
  session_handle 'dd8da7b7-b4fa-4b91-9494-c4cdb8c19575',
  statement 'SELECT * FROM stream_job'
);

CREATE FOREIGN TABLE stream_job (
  value INTEGER,
  stream_id INTEGER,
  event_time TIMESTAMP
)
SERVER flink_server;

SELECT 1 FROM stream_table;
SELECT * FROM stream_job;
--SELECT 
    --o.id AS pg_id,
    --o.name AS pg_name,
    --fs.value,
    --fs.event_time
--FROM objs o
--FULL JOIN stream_job fs
--ON o.id = fs.stream_id
--WHERE fs.event_time > NOW() - INTERVAL '1 minute';
--
