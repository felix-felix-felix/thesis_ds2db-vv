\c pgdb;
SELECT * FROM pg_foreign_server WHERE srvname = 'flink_server';

SELECT * FROM pg_user_mappings WHERE srvname = 'flink_server';

SELECT * FROM flink_stream;
