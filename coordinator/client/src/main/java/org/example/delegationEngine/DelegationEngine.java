package org.example.delegationEngine;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.example.connection.KsqlDBQueryExecutor;
import org.example.connection.QueryExecutor;
import org.example.sql.*;
import org.example.util.HashUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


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

    private String registerKafkaToPostgresql(Sql sourceQuery) {
        String table = null;
        QueryExecutor psql = executorMap.get("postgresql");
        QueryExecutor kafka = executorMap.get("kafka");

        String name = HashUtil.hashString("kafka" + sourceQuery.toString() + System.nanoTime());
        Table stream = sourceQuery.getFrom().get(0);  // Assume single input stream
        String sourceStreamWithAlias = stream.getAlias() == null ? stream.getName() : stream.getName() + " AS " + stream.getAlias();
        String sourceStream = stream.getName();
        String vars = sourceQuery.getSelect().stream().map(s-> s.getName() + " AS " + s.getAlias()).collect(Collectors.joining(", "));
        String varsNameAndDataTypes = sourceQuery.getSelect().stream().map(s-> s.getName() + " " + s.getType()).collect(Collectors.joining(", "));
        String where = sourceQuery.getWhere().toString();
        String ksqlSelectResultTable = String.format("""
                CREATE STREAM %s_ AS
                SELECT
                  %s
                FROM %s
                WHERE %s;""", name, vars, sourceStreamWithAlias, where);
        try {
            kafka.execute(ksqlSelectResultTable);
        } catch (Exception e) {
            log.error(e.getMessage());
        }

        String psqlFdwStmt = String.format("""
        CREATE FOREIGN TABLE %s AS (
           %s
        )
        SERVER kafka_server
        OPTIONS (
            topic '%s',
            format 'json'
        );""", name, varsNameAndDataTypes,name);
        try {
            psql.execute(psqlFdwStmt);
            table = name;
        } catch (Exception e) {
            log.error(e.getMessage());
        }

        return table;
    }
    private String registerPostgresqlToKafka(Sql sourceQuery) {
        String table = null;
        QueryExecutor psql = executorMap.get("postgresql");
        KsqlDBQueryExecutor kafka = (KsqlDBQueryExecutor) executorMap.get("kafka");

        String name = HashUtil.hashString("postgresql" + sourceQuery.toString() + System.nanoTime());
        String createSql = String.format("CREATE TABLE %s AS SELECT %s FROM %s;",
                name,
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
        String connectorName = "jdbc-postgres-" + name;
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
        """, connectorName, name, primary_key);

        try {
            kafka.registerKafkaConnector(connectorJson);
            log.info("Kafka Connect registration complete for table: " + name);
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
                );""", name, varsNameAndDataTypes, connectorName);
        try {
            kafka.execute(kafkaCreate);
            table = name;
        } catch (ExecutionException e) {
            log.error(e.getMessage());
        }
        return table;
    }

    private String registerTable(Sql sql, String source, String target) {
        if (source.equals("postgresql") && target.equals("kafka")) {
            log.info("registerig postgresql select query result as table in kafka");
            return registerPostgresqlToKafka(sql);
        }else if (source.equals("kafka") && target.equals("postgresql")) {
            log.info("registering kafka select query result as table in postgresql");
            return registerKafkaToPostgresql(sql);
        }

        log.error("Send data from source {} to {} is not supported", source, target);
        return null;


    }

    private QueryExecutor getQueryExecutor(String name) {
        return executorMap.get(name);
    }

    public Map<String, Object> execute(String query) throws Exception {
        Map<String, Object> results = new HashMap<String, Object>();
        String tableNames;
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

            tableNames = registerTable(subquery, source_side.getSystem(), target_side.getSystem());
        }
        if (tableNames == null || tableNames.isEmpty()) {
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
