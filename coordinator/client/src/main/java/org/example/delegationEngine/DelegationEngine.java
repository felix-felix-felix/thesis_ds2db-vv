package org.example.delegationEngine;

import java.sql.ResultSet;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

import org.example.connection.KsqlDBQueryExecutor;
import org.example.connection.QueryExecutor;
import org.example.sql.*;
import org.example.util.HashUtil;
import org.example.util.Pair;
import org.example.util.PrintOutput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class DelegationEngine {

    private static final Logger log = LoggerFactory.getLogger(DelegationEngine.class);
    private final Map<String, QueryExecutor> executorMap;
    private final Map<String, List<String>> executoionPlan;
    private final int nameLength = 15;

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
        name = name.substring(0, nameLength);
        Table stream = sourceQuery.getFrom().getFirst();
        String sourceStreamWithAlias = stream.getAlias() == null ? stream.getName() : stream.getName() + " AS " + stream.getAlias();
        String sourceStream = stream.getName();
        String vars = sourceQuery.getSelect().stream().map(s-> s.getAlias() == null ? s.getName() : s.getName() + " AS " + s.getAlias()).collect(Collectors.joining(", "));
        String varsNameAndDataTypes = kafka.getDatatypes(sourceStream, sourceQuery.getSelectNames(false)).stream().map(s-> s.getFirst() + " " + DataTypeMap.kafkaDataTypeToPsql(s.getSecond())).collect(Collectors.joining(", "));
        System.out.println("vars : " + sourceQuery.getSelectNames(false) + "\n" + varsNameAndDataTypes);
        assert vars.isEmpty() || !varsNameAndDataTypes.isEmpty();
        String where = sourceQuery.getWhere().toString();
        where = where.isEmpty() ? "" : " WHERE " + where;
        //String timeout = sourceQuery.getTimeout() != null ? String.format("WHERE ROWTIME >= %d AND ROWTIME < %d") : "";
        String limit = sourceQuery.getLimit() == null ? "" : " LIMIT " + sourceQuery.getLimit();
        String ksqlSelectResultTable = String.format("""
                CREATE STREAM stream_%s  WITH (
                            KAFKA_TOPIC='stream_%s',
                            VALUE_FORMAT='DELIMITED',
                            PARTITIONS=1
                            ) AS
                SELECT
                  %s,
                  ROWTIME AS event_ts
                FROM %s
                %s EMIT CHANGES;""", name, name, vars, sourceStreamWithAlias, where);
        try {
            kafka.execute(ksqlSelectResultTable);
        } catch (Exception e) {
            log.error(e.getMessage());
        }
        if (sourceQuery.getTimeout() != null && false) {
            String createWithTimeout = String.format("""
                CREATE TABLE table_%s
                WITH (KAFKA_TOPIC='stream_%s', VALUE_FORMAT='DELIMITED', RETENTION_MS=%s);
                """, name, name, sourceQuery.getTimeout());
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
        name = name.substring(0, nameLength);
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
        String primaryKey = primary_keys.getFirst();

        // Build connector JSON dynamically

        String connectorName = System.getenv().getOrDefault("CONNECTOR_NAME", "jdbc_postgres_source");
        String host = System.getenv().getOrDefault("DB_HOST", "postgres");
        String port = System.getenv().getOrDefault("DB_PORT", "5432");
        String database = System.getenv().getOrDefault("DB_NAME", "pgdb");
        String user = System.getenv().getOrDefault("DB_USER", "postgres");
        String password = System.getenv().getOrDefault("DB_PASSWORD", "postgres");
        String topicPrefix = System.getenv().getOrDefault("TOPIC_PREFIX", "jdbc-");
        String pollInterval = System.getenv().getOrDefault("POLL_INTERVAL_MS", "5000");
        String mode = System.getenv().getOrDefault("CONNECT_MODE", "bulk");
        //name = "books_meta";
        String connectorJson = String.format("""
    {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:postgresql://%s:%s/%s",
    "connection.user": "%s",
    "connection.password": "%s",
    "table.whitelist": "%s",
    "mode": "%s",
    "topic.prefix": "%s",
    "poll.interval.ms": "%s",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": true,
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": false,
    "topic.name.format": "${table}",
    "transforms": "ExtractKey",
    "transforms.ExtractKey.type": "org.apache.kafka.connect.transforms.ValueToKey",
    "transforms.ExtractKey.fields": "book_id"
    }""",
                //connectorName,  // %s 1 - Connector name
                host, port, database,  // %s 2-4 - PostgreSQL host, port, DB name
                user, password,  // %s 5-6 - DB credentials
                name,  // %s 7 - Table name
                mode,  // %s 8 - bulk/incrementing/etc.
                topicPrefix,  // %s 9 - Kafka topic prefix
                pollInterval,  // %s 10 - Poll interval in ms
                primaryKey
        );

        try {
            kafka.registerKafkaConnector(connectorName, connectorJson);
            log.info("Kafka Connect registration complete for table: {}", name);
        } catch (Exception e) {
            log.error("Failed to register connector: {}", e.getMessage());
            throw new RuntimeException(e);
        }

        String primery_key = psql.getKeys(from).get(0);
        String varsNameAndDataTypes = psql.getDatatypes(from, sourceQuery.getSelectNames(false)).stream().map(s-> s.getFirst() + " " + DataTypeMap.psqlDataTypeToKafka(s.getSecond())).collect(Collectors.joining(", "));
        String varsNameAndDataTypesWithPrimeryKey = Arrays.stream(varsNameAndDataTypes.split(", ")).map((s-> s.contains(primery_key) ? s + " PRIMARY KEY" : s)).collect(Collectors.joining(", "));

        String kafkaCreate = String.format("""
                CREATE STREAM %s (
                %s
                ) WITH (
                KAFKA_TOPIC = '%s%s',
                VALUE_FORMAT = 'JSON',
                PARTITIONS = 1
                );""", name, varsNameAndDataTypes, topicPrefix, name);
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
    private void semiJoin(SqlQuerey sql) {
        Table source = sql.getJoinSource();
        Table target = sql.getJoinTarget();
        // fetch join key that will be send
        Variable key = sql.getJoin().getVar(target);
        if (key == null) {
            throw new RuntimeException("Join variable not found for " + target);
        }
        Subquery subquery = sql.getSubquery().stream()
                .filter(s -> s.getSource().getSystem().equals(target.getSystem()))
                .findFirst()
                .orElse(null);
        Sql registerKeys = null;
        if (subquery != null) {
            Integer limit = subquery.getLimit();
            if (limit != null) {
                registerKeys = new Subquery(target, List.of(key), subquery.getWhere(), limit);
            } else {
                registerKeys = new Subquery(target, List.of(key), subquery.getWhere());
            }
        }

        String table = registerTable(registerKeys, target.getSystem(), source.getSystem());
        if (table == null) {
            throw new RuntimeException("register foreign key to other table failed");
        }
        sql.replaceTableName(source.getName(), table);
        source = new Table(source.getSystem(), source.getDb(), table, target.getAlias());
    }
    private Object execute(SqlQuerey query) throws Exception {
        String tableName;
        if (query.isSemiJoin()) {
            semiJoin(query);
            log.info("semi join query result as table in semi join" + query);
        }
        List<Subquery> subqueries = query.getSubquery();
        String sourceSystem = query.getJoinSource().getSystem();
        Subquery subquery = subqueries.stream()
                .filter(s -> s.getSource().getSystem().equals(sourceSystem))
                .findFirst()
                .orElse(null);

        tableName = registerTable(subquery, query.getJoinSource().getSystem(), query.getJoinTarget().getSystem());
        if (tableName == null || tableName.isEmpty()) {
            throw new RuntimeException("Send tables failed");
        }
        String select = String.join(", ", query.getSelectNames(true));
        String fromTargetAlias = query.getJoinTarget().getAlias();
        String fromTarget =  query.getJoinTarget().getName() + (fromTargetAlias.isEmpty() ? "" : " AS " + fromTargetAlias);
        String fromSourceAlias = query.getJoinSource().getAlias();
        String fromSource = tableName + (fromSourceAlias == null || fromSourceAlias.isEmpty() ? "" : " AS " + fromSourceAlias);

        String from =  fromTarget;
        String where = (query.getWhere(true) != null) ? "WHERE " + query.getWhere(true) : "";
        //where = "WHERE bs.book_id = bm.book_id";
        String pollInterval = System.getenv().getOrDefault("POLL_INTERVAL_MS", "5000");
        String join = "JOIN " + fromSource + (query.getJoinTarget().getSystem().contains("kafka") ? " WITHIN " + pollInterval + " MILLISECONDS" : "") + " ON " + "bs." + query.getJoin().getLeftVar() + " = bm." + query.getJoin().getRightVar();
        String limit = query.getLimit() == null ? "" : "LIMIT " + query.getLimit().toString();
        String sql = String.format("""
                    SELECT %s
                    FROM %s
                    %s %s %s %s;""", select, from, join, where, query.getJoinTarget().getSystem().contains("kafka") ? " EMIT CHANGES" : "", limit).replace("\n"," ");
        //String sql_translated = SqlDialectTranslator.translate(sql, target_side.getSystem());
        System.out.println(query);
        QueryExecutor queryExecutor = getQueryExecutor(query.getJoinTarget().getSystem());
        //System.out.println(sql_translated);
        return queryExecutor.execute(sql, query.getTimeout());
    }
    public Object execute(String query) throws Exception {
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book-stream-output-topic", "book_stream");
        log.info("Executing query {}", query);
        log.info("Joining on side postgres with join type regular join");
        SqlQuerey sqlQuerey1 = new SqlQuerey(query);
        sqlQuerey1.setJoinSide(postgresTable);
        sqlQuerey1.setJoinType(JoinType.JOIN);
        Object result1 = execute(sqlQuerey1);
        PrintOutput.printResult(result1);
        log.info("Joining on side postgres with join type semi join");
        SqlQuerey sqlQuerey2 = new SqlQuerey(query);
        sqlQuerey2.setJoinSide(postgresTable);
        sqlQuerey2.setJoinType(JoinType.SEMIJOIN);
        Object result2 = execute(sqlQuerey2);
        PrintOutput.printResult(result2);
        log.info("Joining on side kafka with join type regular join");
        SqlQuerey sqlQuerey3 = new SqlQuerey(query);
        sqlQuerey3.setJoinSide(kafkaTable);
        sqlQuerey3.setJoinType(JoinType.JOIN);
        Object result3 = execute(sqlQuerey3);
        PrintOutput.printResult(result3);
        log.info("Joining on side kafka with join type semi join");
        SqlQuerey sqlQuerey4 = new SqlQuerey(query);
        sqlQuerey4.setJoinSide(kafkaTable);
        sqlQuerey4.setJoinType(JoinType.SEMIJOIN);
        Object result4 = execute(sqlQuerey4);
        System.out.println("Output = " + result4);
        PrintOutput.printResult(result4);
        return result1;
    }
}
