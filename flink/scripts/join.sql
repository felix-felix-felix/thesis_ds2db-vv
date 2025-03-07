SET 'sql-client.execution.result-mode' = 'TABLEAU';

USE CATALOG my_catalog;

USE default_database;

SELECT * FROM stream_table;

--CREATE TEMPORARY VIEW joined_view AS
--SELECT s.*, p.name AS pg_name 
--FROM stream_table s
--LEFT JOIN postgres_table p 
--ON s.stream_id = p.id;


--SELECT * FROM joined_view;
