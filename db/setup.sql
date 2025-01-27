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
  url 'jdbc:flink://127.0.0.1:8083',
  jarfile '/usr/lib/postgresql/flink-sql-jdbc-driver-bundle-1.20.0.jar',
  querytimeout '59'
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
OPTIONS (user 'Felix', password 'Password');

