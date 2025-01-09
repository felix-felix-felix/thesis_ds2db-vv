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
  drivername 'org.apache.flink.table.jdbc.FlinkDriver',
  url 'jdbc:flink://localhost:8083',
  jarfile '/path/to/flink-sql-jdbc-driver-bundle-1.20.0.jar',
  maxheapsize '256M'
);
CREATE FOREIGN TABLE stream_job (
    value INTEGER
)
  SERVER flink_server
  OPTIONS (
    schema_name 'default_catalog.default_database',
    table_name 'stream_job'
  );
CREATE USER MAPPING FOR postgres
SERVER flink_server
  OPTIONS (username 'flink');
SELECT * FROM stream_job;
