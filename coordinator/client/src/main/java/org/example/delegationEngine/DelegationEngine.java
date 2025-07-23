package org.example.delegationEngine;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.example.connection.KsqlDBQueryExecutor;
import org.example.connection.QueryExecutor;
import org.example.sql.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.google.common.primitives.UnsignedInts.min;

public class DelegationEngine {

    private static final Logger log = LoggerFactory.getLogger(DelegationEngine.class);
    private final Map<String, QueryExecutor> executorMap;
    private final Map<String, List<String>> executoionPlan;

    public DelegationEngine(Map<String, QueryExecutor> queryExecutorMap) {
        this.executorMap = new HashMap<>(queryExecutorMap);
        this.executoionPlan = new HashMap<>();
    }

    public DelegationEngine(Map<String, QueryExecutor> queryExecutorMap, String query)  {
        this(queryExecutorMap);
        try {
            execute(query);
        }catch (Exception e) {
            log.error(e.getMessage());
        }
    }

    public DelegationEngine(Map<String, QueryExecutor> executorMap, Map<String, List<String>> executoionPlan) {
        this.executorMap = executorMap;
        this.executoionPlan = executoionPlan;
    }

    private Table getJoinSide(Join join) {
        // ToDo: use actual statistics for informed decision
        List<Table> keys = new ArrayList<>();
        keys.add(join.getLeftSource());
        keys.add(join.getRightSource());
        Random rand = new Random();
        return keys.get(rand.nextInt(keys.size()));
    }

    private String getJoinType(Join join) {
        // ToDo: use actual statistics for informed decision
        List<String> types = new ArrayList<>();
        types.add("semi");
        types.add("regular");
        Random rand = new Random();
        return types.get(rand.nextInt(types.size()));
    }
    private void sendPostgresqlToKafka(Table sourceTable, Table targetTable, Variable sourceKey, Variable targetKey) {
        List<String> queriesPostgres = new ArrayList<>();
        List<String> queriesKafka = new ArrayList<>();
    }

    private List<String> sendKafkaToPostgresql(Sql sourceQuery) {
        List<String> tables = new ArrayList<>();
        QueryExecutor psql = executorMap.get("postgresql");
        QueryExecutor kafka = executorMap.get("kafka");

        Table stream = sourceQuery.getFrom().get(0);  // Assume single input stream
        String sourceStreamWithAlias = stream.getAlias() == null ? stream.getName() : stream.getName() + " AS " + stream.getAlias();
        String sourceStream = stream.getName();
        String sourceAlias = stream.getAlias() == null ? "" : stream.getAlias();
        String topicName = stream.getName();
        String vars = sourceQuery.getSelectNames().stream().collect(Collectors.joining(", "));
        String varsWithoutAlias = sourceQuery.getSelect().stream().map(Variable::getNameWithoutPrefix).collect(Collectors.joining(", "));
        String varsNameAndDataTypes = sourceQuery.getSelect().stream().map(s-> s.getName() + " " + s.getType()).collect(Collectors.joining(", "));
        String where = sourceQuery.getWhere().toString();

        int batchSize = Integer.parseInt(System.getenv().getOrDefault("BATCH_SIZE", "100"));
        int maxTuples = Integer.parseInt(System.getenv().getOrDefault("MAX_TUPLES", "10000"));
        int totalBatches = (int) Math.ceil((double) maxTuples / batchSize);
        String varsWithName = Arrays.stream(vars.split(", ")).map(s-> {
            return s = s + " AS " + s.split("\\.")[1];
        }).collect(Collectors.joining(", "));
        String ksqlBatchTable = String.format("""
                CREATE STREAM %s_with_batch_id AS
                SELECT
                  %s,
                  CAST(bs.tuple_id / %d AS INTEGER) AS batch_id
                FROM %s
                WHERE %s;""", sourceStream, varsWithName, batchSize, sourceStreamWithAlias, where);
        try {
            kafka.execute(ksqlBatchTable);
        } catch (Exception e) {
            log.error(e.getMessage());
        }
        /*
        String collectList = "COLLECT_LIST(ARRAY<STRUCT< " + sourceQuery.getSelect().stream().map(s-> {
            return s.getName() + " " + s.getType();}).collect(Collectors.joining(", ")) + ">>) data";

        String ksqlBatchTable2 = String.format("""
                CREATE TABLE %s_batches_of_%d AS
                SELECT
                  batch_id,
                  %s
                FROM %s_with_batch_id
                GROUP BY batch_id
                EMIT CHANGES;""", sourceStream, batchSize, collectList, sourceStream);
        try {
            kafka.execute(ksqlBatchTable2);
        }catch (Exception e) {
            log.error(e.getMessage());
        }*/
        int tableSize = Integer.MAX_VALUE;
        /*try {
            int tableSize = kafka.execute("SELECT MAX(batch_id) AS MAX_BATCH_ID_NUM FROM " + sourceStream + "_batches_of_" + batchSize);
        } catch (Exception e) {
           log.error(e.getMessage());
        }*/

        int size = min(totalBatches, tableSize);
        size = 1;
        for (int i = 0; i < size; i++) {
            String ksqlBatchTable3 = String.format("""
              CREATE STREAM %s_batch_id_%d AS
              SELECT batch_id, %s FROM %s_with_batch_id WHERE batch_id = %d
              EMIT CHANGES;""", sourceStream, i,  varsWithoutAlias ,sourceStream, batchSize, i);
            try {
                kafka.execute(ksqlBatchTable3);
            } catch (Exception e) {
                log.error(e.getMessage());
            }

            String psqlFdwStmt = String.format("""
            CREATE FOREIGN TABLE %s_batch_id_%d (
               %s 
            )
            SERVER kafka_server
            OPTIONS (
                topic '%s_batch_id_%d',
                format 'json'
            );""", sourceStream, i, varsNameAndDataTypes, sourceStream, i );
            try {
                psql.execute(psqlFdwStmt);
                tables.add(sourceStream + "_batch_id_" + i );
            } catch (Exception e) {
                log.error(e.getMessage());
            }
        }
        return tables;
    }
    private List<String> sendPostgresqlToKafka(Sql sourceQuery) {
        List<String> tables = new ArrayList<>();
        QueryExecutor psql = executorMap.get("postgresql");
        KsqlDBQueryExecutor kafka = (KsqlDBQueryExecutor) executorMap.get("kafka");

        String tableName = sourceQuery.getFrom().get(0).getName() + "_postgresql_query";
        String createSql = String.format("CREATE TABLE %s AS SELECT %s FROM %s;",
                tableName,
                sourceQuery.getSelect().stream().map(Object::toString).collect(Collectors.joining(", ")),
                sourceQuery.getFrom().get(0).getName());

        try {
            psql.execute(createSql); // <-- Make sure you use executeUpdate for DDL
        } catch (Exception e) {
            log.error("Failed to create table in PostgreSQL: " + e.getMessage());
            throw new RuntimeException(e);
        }
        String primary_key = sourceQuery.getSelect().get(0).getName();

        // Build connector JSON dynamically
        String connectorName = "jdbc-postgres-" + tableName;
        String connectorJson = String.format("""
        {
          "name": "%s",
          "config": {
            "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
            "connection.url": "jdbc:postgresql://postgres:5432/pgdb",
            "connection.user": "postgres",
            "connection.password": "postgres",
            "table.whitelist": "%s",
            "mode": "incrementing",
            "incrementing.column.name": "%s",
            "topic.prefix": "jdbc-postgres",
            "poll.interval.ms": "5000",
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": false,
            "value.converter": "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable": false
          }
        }
        """, connectorName, tableName, primary_key);

        try {
            kafka.registerKafkaConnector(connectorJson);
            log.info("Kafka Connect registration complete for table: " + tableName);
        } catch (Exception e) {
            log.error("Failed to register connector: " + e.getMessage());
            throw new RuntimeException(e);
        }

        String varsNameAndDataTypes = sourceQuery.getSelect().stream().map(s-> s.getName() + " " + s.getType()).collect(Collectors.joining(", "));
        String kafkaCreate = String.format("""
                CREATE TABLE %s (
                %s
                ) WITH (
                KAFKA_TOPIC: '%s',
                VALUE_FORMAT: 'json'
                );""", tableName, varsNameAndDataTypes, connectorName);
        try {
            kafka.execute(kafkaCreate);
            tables.add(tableName);
        } catch (ExecutionException e) {
            log.error(e.getMessage());
        }
        return tables;
    }

    private List<String> sendTable(Sql sql, String source, String target) {
        if (source.equals("postgresql") && target.equals("kafka")) {
            log.info("sending postgresql query to kafka");
            return sendPostgresqlToKafka(sql);
        }else if (source.equals("kafka") && target.equals("postgresql")) {
            log.info("sending kafka query to postgresql");
            return sendKafkaToPostgresql(sql);
        }

        log.error("Send data from source {} to {} is not supported", source, target);
        return null;


    }

    private QueryExecutor getQueryExecutor(String name) {
        return executorMap.get(name);
    }

    public Map<String, Object> execute(String query) throws Exception {
        Map<String, Object> results = new HashMap<String, Object>();
        List<String> tableNames;
        SqlQuerey sqlQuerey = new SqlQuerey(query);
        final Table target_side = new Table("postgresql", "pgdb", "books_meta"); // getJoinSide
        final Table source_side = new Table("kafka", "book-stream-topic", "book_stream"); // other side
        String joinType = getJoinType(sqlQuerey.getJoin());
        joinType = "regular";
        if (joinType.equals("semi")) {
            log.error("Semi join type not supported yet");
            throw new RuntimeException("Semi join type not supported yet");
        } else {
            List<Subquery> subqueries = sqlQuerey.getSubquery();
            String sourceSystem = source_side.getSystem();
            Subquery subquery = subqueries.stream()
                    .filter(s -> s.getSource().getSystem().equals(sourceSystem))
                    .findFirst()
                    .orElse(null);

            tableNames = sendTable(subquery, source_side.getSystem(), target_side.getSystem());
        }
        if (tableNames == null || tableNames.size() == 0) {
            throw new RuntimeException("Send tables failed");
        }
        QueryExecutor queryExecutor = getQueryExecutor(target_side.getSystem());
/*
        String select  = String.format("""
                SELECT %s 
                FROM %s, %s;""", sqlQuerey.getSelect(), );*/
        return results;
    }
}
