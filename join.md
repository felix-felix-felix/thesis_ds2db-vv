#### To join DBMSes PostgreSQL and SPE flink on flink side 
$$
2^2
$$
build, start , initialize : containers and network

```shell
ls
```
```shell
make && make build && make log
```
## setup postgres 
```SQL 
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
  url 'jdbc:flink://sql-client:8083',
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
OPTIONS (user '', password '');
```
```shell
make psql script=postgresql/scripts/setup.sql
```
```output
docker cp postgresql/scripts/setup.sql postgres:/tmp/script.sql
Successfully copied 2.56kB to postgres:/tmp/script.sql
docker exec -it postgres psql -U postgres -d pgdb -f /tmp/script.sql
psql:/tmp/script.sql:4: ERROR:  relation "objs" already exists
INSERT 0 2
psql:/tmp/script.sql:8: ERROR:  extension "jdbc_fdw" already exists
CREATE SERVER
CREATE FOREIGN TABLE
CREATE USER MAPPING
```

## then join in flink
```SQL 
SET 'sql-client.execution.result-mode' = 'TABLEAU';

CREATE CATALOG pg_catalog WITH(
    'type' = 'jdbc',
    'default-database' = 'pgdb',
    'username' = 'postgres',
    'password' = 'postgres',
    'base-url' = 'jdbc:postgresql://postgres:5432'
);

SELECT * FROM pg_catalog.pgdb.objs;

CREATE TABLE stream_table (
    stream_id INT,
    val STRING,
    `event_time` TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1',
    'fields.stream_id.kind' = 'sequence',
    'fields.stream_id.start' = '1',
    'fields.stream_id.end' = '1000',
    'fields.val.length' = '10'
);

SELECT *
FROM pg_catalog.pgdb.objs, stream_table
WHERE pg_catalog.pgdb.objs.id = stream_table.stream_id;
```

```shell
 make flink script=flink/scripts/join.sql
```

```output
docker cp flink/scripts/join.sql sql-client:/tmp/script.sql
Successfully copied 2.56kB to sql-client:/tmp/script.sql
docker exec -it sql-client /opt/sql-client/sql-client.sh -f /tmp/script.sql
Starting cluster.
Starting standalonesession daemon on host ae0cc1932285.
Starting taskexecutor daemon on host ae0cc1932285.
[INFO] Executing SQL from file.

Command history file path: /root/.flink-sql-history
Flink SQL> [INFO] Execute statement succeed.

Flink SQL>
> CREATE CATALOG pg_catalog WITH(
>     'type' = 'jdbc',
>     'default-database' = 'pgdb',
>     'username' = 'postgres',
>     'password' = 'postgres',
>     'base-url' = 'jdbc:postgresql://postgres:5432'
> )[INFO] Execute statement succeed.

Flink SQL> +----+-------------+--------------------------------+
| op |          id |                           name |
+----+-------------+--------------------------------+
| +I |           1 |                              A |
| +I |           2 |                              B |
| +I |           3 |                              A |
| +I |           4 |                              B |
+----+-------------+--------------------------------+
Received a total of 4 rows (2.32 seconds)

Flink SQL>
> CREATE TABLE stream_table (
>     stream_id INT,
>     val STRING,
>     `event_time` TIMESTAMP(3)
> ) WITH (
>     'connector' = 'datagen',
>     'rows-per-second' = '1',
>     'fields.stream_id.kind' = 'sequence',
>     'fields.stream_id.start' = '1',
>     'fields.stream_id.end' = '1000',
>     'fields.val.length' = '10'
> )[INFO] Execute statement succeed.

Flink SQL> +----+-------------+--------------------------------+-------------+--------------------------------+-------------------------+
| op |          id |                           name |   stream_id |                            val |              event_time |
+----+-------------+--------------------------------+-------------+--------------------------------+-------------------------+
| +I |           1 |                              A |           1 |                     4df04331f2 | 2025-05-15 12:26:34.947 |
| +I |           2 |                              B |           2 |                     e514823b31 | 2025-05-15 12:26:35.931 |
| +I |           3 |                              A |           3 |                     889615c5b7 | 2025-05-15 12:26:36.931 |
| +I |           4 |                              B |           4 |                     b96785ea5d | 2025-05-15 12:26:37.931 |

Flink SQL>
Shutting down the session...
done.
```
#### Join flink in postgres 
```shell

```

```shell
```

```shell
```

```shell
```
```shell
```
```flink 

```

