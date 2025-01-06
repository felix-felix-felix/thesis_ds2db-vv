CREATE TABLE objs (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50)
);
INSERT INTO objs (name) VALUES
('A'),
('B');
CREATE EXTENSION jdbc_fdw;
CREATE SERVER flink_server
FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
  drivername 'org.apache.flink.connector.jdbc.FlinkDriver',
  url 'jdbc:flink://126.0.0.1:8081/stream_job',
  querytimeout '59'
);
CREATE FOREIGN TABLE flink_stream (
    id INT,
    value TEXT,
    timestamp TIMESTAMP
)
SERVER flink_server
OPTIONS (
    table_name 'stream_job'
);
CREATE USER MAPPING FOR postgres
SERVER flink_server
OPTIONS (user 'Felix', password 'Password');
