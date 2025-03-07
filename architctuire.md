## Current State and Architecture of Thesis Behaghel

### Content

This thesis explores the efficiency of semi-joins versus regular joins between DataStreams and databases. The goal is to implement an infrastructure that registers the stream as foreign data in the database, enabling the stream data to be joined with the database. By using runtime statistics, the system aims to determine whether a regular join or a semi-join is more efficient for a given join operation.

### Implementation

**Plan**

PostgreSQL will be used for the database, and Flink will be used for the datastream. The datastream will operate on a Flink minicluster, sourcing data continuously. This datastream will then be transformed into a stream table using the StreamTableEnvironment and registered as a temporary view[6].

**Flink -> PSQL**
```sql
CREATE TABLE stream_table (
    stream_id INT,
    val STRING,
    `event_time` TIMESTAMP(3)
) WITH (
    'connector' = 'datagen',
    'rows-per-second' = '1'
);
```
The datastream will be registered as a foreign table using jdbc_fdw in the database, allowing the database to join with the datastream.
```sql
CREATE SERVER flink_server
FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
    drivername 'org.apache.flink.table.jdbc.FlinkDriver',
    url 'jdbc:flink://sql-gateway:8083',
    jarfile '/usr/lib/postgresql/flink-sql-jdbc-driver-bundle-1.19.0.jar'
);
CREATE FOREIGN TABLE flink_stream (
    stream_id INTEGER,
    val VARCHAR,
    event_time TIMESTAMP(3)
) SERVER flink_server OPTIONS (
    table_name 'stream_table'
);
```
**PSQL -> Flink (cdc)**
```sql
CREATE TABLE postgres_table (
    id INT,
    name STRING,
    `timestamp` TIMESTAMP(3)
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'localhost',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'pgdb',
    'schema-name' = 'public',
    'table-name' = 'objs',
    'slot.name' = 'flink'
);
```
**PSQL -> Flink (jdbc)**

Not yet implemented.

**Join between DataStream and Database**
```sql
SELECT
    base_table.id AS pg_id,
    base_table.name AS pg_name,
    flink_stream.value AS flink_value
FROM
    base_table
JOIN
    flink_stream
ON
    base_table.id = flink_stream.id;
```
**Semi-Join between DataStream and Database**
```sql
SELECT
  base_table.id AS pg_id,
  base_table.name AS pg_name,
  flink_stream.value
FROM
  base_table
WHERE EXISTS (
  SELECT 1 FROM flink_stream
  WHERE flink_stream.id = base_table.id
)
```

## Architecture

### System Components

**Stream Processing Layer**

*   An Apache Flink minicluster processes streaming data.
*   Stream data is converted to a temporary view using the DataStream or StreamTableEnvironment API, and a temporary view is created[6].
*   The view is registered in PostgreSQL via JDBC Foreign Data Wrapper[3].
*   Stream statistics are collected using the Flink metrics API[5].

**Database Layer**

*   A PostgreSQL database contains the base tables.
*   The JDBC FDW extension is enabled to allow access to Flink temporary views[3].
*   Statistics collection is enabled for both local and foreign tables[7].

**Optimization Layer**

*   A custom optimizer component evaluates the efficiency of semi-joins versus regular joins.
*   A statistics collector gathers metrics from both systems.
*   A decision engine determines the optimal join strategy.
*   The optimized join plan includes TotalTime, ResponseTime, and BytesSent.

### Statistics Collection

**Stream Statistics**

*   Number of records processed per time[5].
*   State size and checkpoint metrics[4].

**Database Statistics**

*   Table sizes and row counts[7].
*   Index statistics and access patterns[7].
*   I/O costs for different join strategies[7].
*   Query execution times.

```sql
ANALYZE stream_view;
ANALYZE base_table;
```

### Optimization Process

1.  **Statistics Gathering**
    *   Collect stream metrics via the Flink metrics system.
    *   Gather PostgreSQL table statistics using ANALYZE.
    *   Monitor actual query execution patterns.
2.  **Cost Estimation**
    *   Calculate estimated costs for a regular join.
    *   Estimate network transfer costs for a semi-join.
    *   Consider state size impact for stream processing[4].
    *   Factor in data distribution[4].
3.  **Decision Making**
    *   Compare costs of semi-join vs. regular join.
    *   Consider current system load and resources.
    *   Account for data freshness requirements.
    *   Make a join strategy recommendation.

### Architecture Draft

*   Build a container X that connects to the Flink metrics API and to the Postgres database.
*   X comunicates with client, contains execution and delegation engine.
*   Gather relevant statistics and analyze them with NumPy.
*   Make execution plan based on statitics and send join delegation.
*   A join can be conducted in four ways:

|                | flink-side | psql-side     |
| :------------- | :--------- | :------------ |
| semi-join      |    x1      |     x2        |
| not-semi-join  |    y1      |     y2        |

*   recive data and send it to client.

### Additional ideas 

*   can join PSQL -> Flink be made more efficient with flink fast joins [10] 
*   is it possible to utalize / combine flink join types Lookup Join, Interval Join, Temporal Join, and Window Join and psql join types Nested Loop, Hash Join, Merge Join

Citations
[1] https://www.geeksforgeeks.org/difference-between-anti-join-and-semi-join/
[2] https://sqlperformance.com/2018/02/sql-plan/row-goals-part-2-semi-joins
[3] https://www.progress.com/tutorials/jdbc/querying-external-data-from-postgresql-using-jdbc-fdw
[4] https://getindata.com/blog/optimizing-flink-sql-joins-state-management-efficient-checkpointing/
[5] https://docs.confluent.io/cloud/current/flink/operate-and-deploy/monitor-statements.html
[6] https://docs.cloudera.com/csa/1.11.1/how-to-flink/topics/csa-conv-stream-table.html
[7] https://www.postgresql.eu/events/pgconfde2024/sessions/session/5369/slides/523/Understanding%20PostgreSQL%20statistics%20to%20optimize%20performance%20-%20pgconfDE2024.pdf 
[8] https://www.crunchydata.com/blog/performance-tips-for-postgres-fdw
[9] https://www.researchgate.net/publication/273012078_Analysis_of_Joins_and_Semi_Joins_in_a_Distributed_Database_Queries
[10] https://www.alibabacloud.com/blog/600148
