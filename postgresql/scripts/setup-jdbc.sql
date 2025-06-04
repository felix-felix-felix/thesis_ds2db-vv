--CREATE DATABASE jdbcdb;
--CREATE USER flink WITH PASSWORD 'flink';
--GRANT ALL PRIVILEGES ON DATABASE jdbc_db TO flink;
--\c jdbcdb 
--GRANT ALL ON SCHEMA public TO flink;
--GRANT USAGE ON SCHEMA public TO flink;
--GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO flink;
--ALTER DEFAULT PRIVILEGES IN SCHEMA public
--GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO flink;
--SELECT grantee, privilege_type 
--FROM information_schema.role_table_grants 
--WHERE grantee = 'flink';

\c pgdb;


CREATE TABLE pgtable (
    stream_id INT,
    val TEXT,
    event_time TIMESTAMP(3)
);

