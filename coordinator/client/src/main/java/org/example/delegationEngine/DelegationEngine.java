package org.example.delegationEngine;

import java.sql.ResultSet;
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
        Table stream = sourceQuery.getFrom().getFirst();  // Assume single input stream
        String sourceStreamWithAlias = stream.getAlias() == null ? stream.getName() : stream.getName() + " AS " + stream.getAlias();
        String sourceStream = stream.getName();
        String vars = sourceQuery.getSelect().stream().map(s-> s.getAlias() == null ? s.getName() : s.getName() + " AS " + s.getAlias()).collect(Collectors.joining(", "));
        String varsNameAndDataTypes = kafka.getDatatypes(sourceStream, sourceQuery.getSelectNames(false)).stream().map(s-> s.getFirst() + " " + DataTypeMap.kafkaDataTypeToPsql(s.getSecond())).collect(Collectors.joining(", "));
        System.out.println("vars : " + sourceQuery.getSelectNames(false) + "\n" + varsNameAndDataTypes);
        assert vars.isEmpty() || !varsNameAndDataTypes.isEmpty();
        String where = sourceQuery.getWhere().toString();
        where = where.isEmpty() ? "" : " WHERE " + where;
        String ksqlSelectResultTable = String.format("""
                CREATE STREAM stream_%s  WITH (
                            KAFKA_TOPIC='stream_%s',
                            VALUE_FORMAT='DELIMITED',
                            PARTITIONS=1
                            ) AS
                SELECT
                  %s
                FROM %s
                %s EMIT CHANGES;""", name, name, vars, sourceStreamWithAlias, where);
        try {
            kafka.execute(ksqlSelectResultTable);
        } catch (Exception e) {
            log.error(e.getMessage());
        }

        String psqlFdwStmt = String.format("""
        CREATE FOREIGN TABLE table_%s (
           %s
        )
        SERVER kafka_server
        OPTIONS (
            topic 'stream_%s',
            format 'csv'
        );""", name, varsNameAndDataTypes, name);
        try {
            psql.execute(psqlFdwStmt);
            table = name;
        } catch (Exception e) {
            log.error(e.getMessage());
        }

        return "table_" + table;
    }


    private String registerPostgresqlToKafka(Sql sourceQuery) {
        String table = null;
        QueryExecutor psql = executorMap.get("postgresql");
        KsqlDBQueryExecutor kafka = (KsqlDBQueryExecutor) executorMap.get("kafka");

        String name = "table_" + HashUtil.hashString("postgresql" + sourceQuery.toString() + System.nanoTime());
        String select = sourceQuery.getSelect().stream().map(Object::toString).collect(Collectors.joining(", "));
        String from = sourceQuery.getFrom().getFirst().getName();
        String where = sourceQuery.getWhere().toString().isEmpty() ? "" : " WHERE " + sourceQuery.getWhere().toString();
        String createSql = String.format("CREATE TABLE %s AS SELECT %s FROM %s%s;",
                name, select, from, where);
        try {
            psql.execute(createSql);
        } catch (Exception e) {
            log.error("Failed to create table in PostgreSQL: {}", e.getMessage());
            throw new RuntimeException(e);
        }
        List<String> primary_keys = psql.getKeys(from);
        String primary_key = primary_keys.getFirst();

        // Build connector JSON dynamically
        String connectorName = "jdbc-postgres-" + name;
        String schemaRegistryUrl = System.getenv().getOrDefault("SCHEMA_REGISTRY_URL", "http://localhost:8081");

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
    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "%s",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "%s"
  }
}
""", connectorName, name, primary_key, schemaRegistryUrl, schemaRegistryUrl);

        try {
            kafka.registerKafkaConnector(connectorJson);
            log.info("Kafka Connect registration complete for table: {}", name);
        } catch (Exception e) {
            log.error("Failed to register connector: {}", e.getMessage());
            throw new RuntimeException(e);
        }

        String primery_key = psql.getKeys(from).get(0);
        String varsNameAndDataTypes = psql.getDatatypes(from, sourceQuery.getSelectNames(false)).stream().map(s-> s.getFirst() + " " + DataTypeMap.psqlDataTypeToKafka(s.getSecond())).collect(Collectors.joining(", "));
        String varsNameAndDataTypesWithPrimeryKey = Arrays.stream(varsNameAndDataTypes.split(", ")).map((s-> s.contains(primery_key) ? s + " PRIMARY KEY" : s)).collect(Collectors.joining(", "));

        String kafkaCreate = String.format("""
                CREATE TABLE %s (
                %s
                ) WITH (
                KAFKA_TOPIC = '%s',
                VALUE_FORMAT = 'AVRO',
                PARTITIONS = 1
                );""", name, varsNameAndDataTypesWithPrimeryKey, connectorName);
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

    public Object execute(String query) throws Exception {
        String tableName;
        SqlQuerey sqlQuerey = new SqlQuerey(query);
        final Table source_side = new Table("postgresql", "pgdb", "books_meta"); // getJoinSide
        final Table target_side = new Table("kafka", "book-stream-topic", "book_stream"); // other side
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

            tableName = registerTable(subquery, source_side.getSystem(), target_side.getSystem());
        }
        if (tableName == null || tableName.isEmpty()) {
            throw new RuntimeException("Send tables failed");
        }
        String select = String.join(", ", sqlQuerey.getSelectNames(true));
        String fromTargetAlias = sqlQuerey.getFromAlias(target_side.getName());
        String fromTarget =  target_side.getName() + (fromTargetAlias.isEmpty() ? "" : " AS " + fromTargetAlias);
        String fromSourceAlias = sqlQuerey.getFromAlias(source_side.getName());
        String fromSource = tableName + (fromSourceAlias.isEmpty() ? "" : " AS " + fromSourceAlias);

        String from =  fromTarget;
        String where = (sqlQuerey.getWhere(true) != null) ? "WHERE " + sqlQuerey.getWhere(true) : "";
        //where = "WHERE bs.book_id = bm.book_id";
        String join = "JOIN " + fromSource + " ON " + "bs." +sqlQuerey.getJoin().getLeftVar() + " = bm." + sqlQuerey.getJoin().getRightVar();
        String sql = String.format("""
                    SELECT %s
                    FROM %s
                    %s EMIT CHANGES LIMIT 50;""", select, from, join).replace("\n"," ");
        //String sql_translated = SqlDialectTranslator.translate(sql, target_side.getSystem());
        QueryExecutor queryExecutor = getQueryExecutor(target_side.getSystem());
        Object result = queryExecutor.execute(sql);
        //System.out.println(sql_translated);
        return result;
    }
}
