# Current State and Architecture of Thesis Behaghel
## Current State
### Content
This thesis aims to evaluate the utility of semi-joins vs. regular joins between DataStreams and databases. We will implement a infrastructure that registers the stream as foreign data in the database and make the stream data joinable to the database. The goal is to decide based on run time statistics whether for a given join operation it is more efficient for the optimizer to implement the join as a regular join or as a semi join. 

### Implementation
**Plan**
For the database we will use postgresql and for the datastream a Klink.
The datastream runs on a Flink minicluster. The Datastream is created from a datasource, constantly producing data.
 Then it si transformed into a stream table using the StreamTableEnvironment and registered as a temporary view.
```Java
DataStream<Integer> sourceStream = env.addSource(new RandomBinaryGenerator());
Table sourceTable = tEnv.fromDataStream(sourceStream,
        Schema.newBuilder()
                .column("f0", DataTypes.INT())
                .build());
tEnv.createTemporaryView("stream_job", sourceTable);
```
The datastream will be registered as a foreign table using jdbc fdw in the database and the database will be able to join with the datastream.
```SQL
CREATE SERVER flink_server 
FOREIGN DATA WRAPPER jdbc_fdw
OPTIONS (
  drivername 'org.apache.flink.connector.jdbc.FlinkDriver',
  url 'jdbc:flink://127.0.0.1:8083/stream_job',
  querytimeout '59'
);
CREATE FOREIGN TABLE stream_job (
    f0 INTEGER
)
  SERVER flink_server
  OPTIONS (
    schema_name 'default_catalog.default_database',
    table_name 'stream_job'
);
```
Join between DataStream and Database
```SQL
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
Semi-Join between DataStream and Database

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
**Reality**
im currently struggling with the setup of the flink datastream and the class RandomBinaryGenerator. If i build the Stream from elements everything works fine but if i use the RandomBinaryGenerator it returns an StreamTaskException.
```shell
org.apache.flink.streaming.runtime.tasks.StreamTaskException: Cannot load user class: org.example.RandomBinaryGenerator Caused by: java.lang.ClassNotFoundException: org.example.RandomBinaryGenerator
```
I believe this is due to an version mismatch, that negatively affects the ClassLoader but im no Java main. Someone helping on Stackoverflow is still pending [10]. Idk if it is that big of an issue as RandomBinaryGenerator is just for early testing, but i would prefer to figure it out before proceeding as loading classes might be needed anyways later.

## Architecture
### System Components

**Stream Processing Layer**
- Apache Flink minicluster processing streaming data
- Stream data converted to temporary view using Datastream or StreamTableEnvironment API and create temporary view [6]
- View registered in PostgreSQL via JDBC Foreign Data Wrapper[3]
- Stream statistics collected using Flink metrics API[5]

**Database Layer** 
- PostgreSQL database containing the base tables
- JDBC FDW extension enabled to access Flink temporary views[3]
- Statistics collection enabled for both local and foreign tables[7]

**Optimization Layer**
- Custom optimizer component to evaluate semi-join vs regular join efficiency
- Statistics collector gathering metrics from both systems
- Decision engine to determine optimal join strategy

### Statistics Collection

**Stream Statistics**
- Number of records processed per minute[5]
- Stream watermarks and processing time[5]
- State size and checkpoint metrics[4]

**Database Statistics**
- Table sizes and row counts[7]
- Index statistics and access patterns[7]
- I/O costs for different join strategies[7]
- Query execution times for sample workloads

```sql
ANALYZE stream_view;
ANALYZE base_table;
```

### Optimization Process

1. **Statistics Gathering**
   - Collect stream metrics via Flink metrics system
   - Gather PostgreSQL table statistics using ANALYZE
   - Monitor actual query execution patterns
   - Monitor Totaltime, ResponseTime and BytesSent [9]

2. **Cost Estimation**
   - Calculate estimated I/O costs for regular join
   - Estimate network transfer costs for semi-join
   - Consider state size impact for stream processing
   - Factor in data skew and distribution[4]

3. **Decision Making**
   - Compare costs of semi-join vs regular join
   - Consider current system load and resources
   - Account for data freshness requirements
   - Make join strategy recommendation

Citations:
[1] https://www.geeksforgeeks.org/difference-between-anti-join-and-semi-join/
[2] https://sqlperformance.com/2018/02/sql-plan/row-goals-part-2-semi-joins
[3] https://www.progress.com/tutorials/jdbc/querying-external-data-from-postgresql-using-jdbc-fdw
[4] https://getindata.com/blog/optimizing-flink-sql-joins-state-management-efficient-checkpointing/
[5] https://docs.confluent.io/cloud/current/flink/operate-and-deploy/monitor-statements.html
[6] https://docs.cloudera.com/csa/1.11.1/how-to-flink/topics/csa-conv-stream-table.html
[7] https://www.postgresql.eu/events/pgconfde2024/sessions/session/5369/slides/523/Understanding%20PostgreSQL%20statistics%20to%20optimize%20performance%20-%20pgconfDE2024.pdf 
[8] https://www.crunchydata.com/blog/performance-tips-for-postgres-fdw
[9] https://www.researchgate.net/publication/273012078_Analysis_of_Joins_and_Semi_Joins_in_a_Distributed_Database_Queries
[10] https://stackoverflow.com/questions/79342942/flink-encounters-streamtaskexeption-because-it-cant-resolve-class