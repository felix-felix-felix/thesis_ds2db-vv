package org.example.delegationEngine;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

import org.example.conf.Config;
import org.example.connection.Executor;
import org.example.sql.*;
import org.example.util.HashUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.lang.Thread.sleep;


public class DelegationEngine {

    private static final Logger log = LoggerFactory.getLogger(DelegationEngine.class);
    private final Config config = new Config();
    private Executor executor;
    private final int nameLength = 15;

    public DelegationEngine(Executor executor) {
        this.executor = executor;
    }
    public DelegationEngine() {
        this.executor = new Executor();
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

    private CompletableFuture<String> registerKafkaToPostgresql(Sql sourceQuery) {
        return CompletableFuture.supplyAsync(() -> {
            String table = null;

            String name = HashUtil.hashString("kafka" + sourceQuery.toString() + System.nanoTime());
            name = name.substring(0, nameLength);
            Table stream = sourceQuery.getFrom().getFirst();
            String sourceStreamWithAlias = stream.getAlias() == null ? stream.getName() : stream.getName() + " AS " + stream.getAlias();
            String sourceStream = stream.getName();

            String vars = sourceQuery.getSelect().stream()
                    .map(s -> s.getAlias() == null ? s.getName() : s.getName() + " AS " + s.getAlias())
                    .collect(Collectors.joining(", "));

            String varsNameAndDataTypes = executor.getExecutor("kafka")
                    .getDatatypes(sourceStream, sourceQuery.getSelectNames(false))
                    .stream()
                    .map(s -> s.getFirst() + " " + DataTypeMap.kafkaDataTypeToPsql(s.getSecond()))
                    .collect(Collectors.joining(", "));

            log.info("vars : {} \n{}", sourceQuery.getSelectNames(false), varsNameAndDataTypes);

            assert vars.isEmpty() || !varsNameAndDataTypes.isEmpty();

            String where = sourceQuery.getWhere().toString();
            where = where.isEmpty() ? "" : " WHERE " + where;
            String limit = sourceQuery.getLimit() == null ? "" : " LIMIT " + sourceQuery.getLimit();

            Integer partitions = config.getKsql().getPartition();
            String ksqlSelectResultTable = String.format("""
                CREATE STREAM stream_%s  WITH (
                            KAFKA_TOPIC='stream_%s',
                            VALUE_FORMAT='DELIMITED',
                            PARTITIONS=%s
                            ) AS
                SELECT
                  %s,
                  ROWTIME AS event_ts
                FROM %s
                %s EMIT CHANGES;""", name, name, partitions, vars, sourceStreamWithAlias, where);

            try {
                executor.executeAsync("kafka", ksqlSelectResultTable)
                        .exceptionally(ex -> { log.error("Kafka execution failed: {}", ex.getMessage()); return null; })
                        .join();
            } catch (Exception e) {
                log.error("Kafka statement error: {}", e.getMessage());
            }

            // Optional timeout table
            if (sourceQuery.getTimeout() != null && false) {
                String createWithTimeout = String.format("""
                CREATE TABLE table_%s
                WITH (KAFKA_TOPIC='stream_%s', VALUE_FORMAT='DELIMITED', RETENTION_MS=%s);
                """, name, name, sourceQuery.getTimeout());
                executor.executeAsync("kafka", createWithTimeout)
                        .exceptionally(ex -> { log.error("Timeout table creation failed: {}", ex.getMessage()); return null; })
                        .join();
            }

            String psqlFdwStmt = String.format("""
        CREATE FOREIGN TABLE table_%s (
           %s,
           event_ts BIGINT
        )
        SERVER kafka_server
        OPTIONS (
            topic 'stream_%s',
            format 'csv'
        );""", name, varsNameAndDataTypes, name);

            try {
                executor.executeAsync("postgres", psqlFdwStmt)
                        .exceptionally(ex -> { log.error("Postgres FDW creation failed: {}", ex.getMessage()); return null; })
                        .join();
                table = name;
            } catch (Exception e) {
                log.error("Postgres error: {}", e.getMessage());
            }

            return "table_" + table;
        }, executor.getAsyncPool());
    }


    private String registerPostgresqlToKafka(Sql sourceQuery) {
        String table = null;

        String name = "table_" + HashUtil.hashString("postgresql" + sourceQuery.toString() + System.nanoTime());
        name = name.substring(0, nameLength);
        String select = sourceQuery.getSelect().stream().map(Object::toString).collect(Collectors.joining(", "));
        String from = sourceQuery.getFrom().getFirst().getName();
        String where = sourceQuery.getWhere().toString().isEmpty() ? "" : " WHERE " + sourceQuery.getWhere().toString();
        String createSql = String.format("CREATE TABLE %s AS SELECT %s FROM %s%s;",
                name, select, from, where);
        try {
            executor.execute("postgres", createSql);
        } catch (Exception e) {
            log.error("Failed to create table in PostgreSQL: {}", e.getMessage());
            throw new RuntimeException(e);
        }
        List<String> primary_keys = executor.getExecutor("postgres").getKeys(from);
        String primaryKey = primary_keys.getFirst();

        // Build connector JSON dynamically

        String connectorName = "jdbc_postgres_source_" + name;
        String host = config.getPostgres().getHost();
        host = host.equals("localhost") ? "postgres" : host;
        String port = config.getPostgres().getPort();
        String database = config.getPostgres().getDb();
        String user = config.getPostgres().getUser();
        String password = config.getPostgres().getPassword();
        String topicPrefix = config.getJdbc().getTopicPrefix();
        Integer pollInterval = config.getJdbc().getPollInterval();
        String mode = config.getJdbc().getConnectionMode();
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
    "transforms.ExtractKey.fields": "%s"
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
            executor.getKsqlDBQueryExecutor().registerKafkaConnector(connectorName, connectorJson);
            log.info("Kafka Connect registration complete for table: {}", name);
        } catch (Exception e) {
            log.error("Failed to register connector: {}", e.getMessage());
            throw new RuntimeException(e);
        }

        String primery_key = executor.getExecutor("postgres").getKeys(from).get(0);
        String varsNameAndDataTypes = executor.getExecutor("postgres").getDatatypes(from, sourceQuery.getSelectNames(false)).stream().map(s-> s.getFirst() + " " + DataTypeMap.psqlDataTypeToKafka(s.getSecond())).collect(Collectors.joining(", "));
        String varsNameAndDataTypesWithPrimeryKey = Arrays.stream(varsNameAndDataTypes.split(", ")).map((s-> s.contains(primery_key) ? s + " PRIMARY KEY" : s)).collect(Collectors.joining(", "));
        String valueFormat = config.getKsql().getFormat();
        Integer partitions = config.getKsql().getPartition();

        String kafkaCreate = String.format("""
                CREATE STREAM %s (
                %s
                ) WITH (
                KAFKA_TOPIC = '%s%s',
                VALUE_FORMAT = '%s'
                );""", name, varsNameAndDataTypes, topicPrefix, name, valueFormat, partitions);

        while (!executor.getKsqlDBQueryExecutor().topicExists(config.getJdbc().getTopicPrefix() + name)){
            try {
                sleep(100);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        executor.execute("kafka", kafkaCreate);
        table = name;

        return table;
    }

    private CompletableFuture<String> registerPostgresqlToKafka1(Sql sourceQuery) {
        return CompletableFuture.supplyAsync(() -> {
                    String name = "table_" + HashUtil.hashString("postgresql" + sourceQuery.toString() + System.nanoTime());
                    return name.substring(0, nameLength);
                }, executor.getAsyncPool())
                // 1: Create table in Postgres
                .thenCompose(name -> {
                    String select = sourceQuery.getSelect().stream()
                            .map(Object::toString)
                            .collect(Collectors.joining(", "));
                    String from = sourceQuery.getFrom().getFirst().getName();
                    String primaryKey = executor.getExecutor("postgres").getKeys(from).get(0);

                    String varsNameAndDataTypesPsql = executor.getExecutor("postgres")
                            .getDatatypes(from, sourceQuery.getSelectNames(false))
                            .stream()
                            .map(s -> s.getFirst() + " " + s.getSecond())
                            .collect(Collectors.joining(", "));

                    String varsNameAndDataTypesWithPK = Arrays.stream(varsNameAndDataTypesPsql.split(", "))
                            .map(s -> s.contains(primaryKey) ? s + " PRIMARY KEY" : s)
                            .collect(Collectors.joining(", "));

                    String where = sourceQuery.getWhere().toString().isEmpty()
                            ? ""
                            : " WHERE " + sourceQuery.getWhere().toString();

                    String createSql = String.format("CREATE TABLE %s (%s);", name, varsNameAndDataTypesWithPK);
                    String insertSql = String.format(
                            "INSERT INTO %s (%s) SELECT %s FROM %s%s;",
                            name, select, select, from, where
                    );

                    return executor.executeAsync("postgres", createSql)
                            .thenApply(result -> {
                                log.info("Created table {} in PostgreSQL", name);
                                return new AbstractMap.SimpleEntry<>(name, insertSql);
                            });
                })
                // 2: Run Postgres INSERT data into table + Kafka connector registration in parallel
                .thenCompose(entry -> {
                    String name = entry.getKey();
                    String insertSql = entry.getValue();

                    // INSERT task
                    CompletableFuture<Void> insertFuture = executor.executeAsync("postgres", insertSql)
                            .thenAccept(v -> log.info("Data inserted into {}", name));

                    // Kafka connector task
                    String from = sourceQuery.getFrom().getFirst().getName();
                    String primaryKey = executor.getExecutor("postgres").getKeys(from).get(0);

                    String host = config.getPostgres().getHost().equals("localhost") ? "postgres" : config.getPostgres().getHost();
                    String port = config.getPostgres().getPort();
                    String database = config.getPostgres().getDb();
                    String user = config.getPostgres().getUser();
                    String password = config.getPostgres().getPassword();
                    String topicPrefix = config.getJdbc().getTopicPrefix();
                    Integer pollInterval = config.getJdbc().getPollInterval();
                    String mode = config.getJdbc().getConnectionMode();

                    String connectorName = "jdbc_postgres_source_" + name;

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
    "transforms.ExtractKey.fields": "%s"
    }""",
                            host, port, database,
                            user, password,
                            name, mode, topicPrefix, pollInterval, primaryKey
                    );

                    CompletableFuture<Void> kafkaFuture = executor.registerKafkaTopicAsync(connectorName, connectorJson)
                            .thenAccept(v -> log.info("Kafka Connect registration complete for table: {}", name));

                    return CompletableFuture.allOf(insertFuture, kafkaFuture).thenApply(v -> name);
                })
                // 3: Create KSQL stream
                .thenCompose(name -> {
                    String from = sourceQuery.getFrom().getFirst().getName();
                    String primKey = executor.getExecutor("postgres").getKeys(from).get(0);

                    String varsNameAndDataTypes = executor.getExecutor("postgres")
                            .getDatatypes(from, sourceQuery.getSelectNames(false))
                            .stream()
                            .map(s -> s.getFirst() + " " + DataTypeMap.psqlDataTypeToKafka(s.getSecond()))
                            .collect(Collectors.joining(", "));

                    String varsNameAndDataTypesWithPK = Arrays.stream(varsNameAndDataTypes.split(", "))
                            .map(s -> s.contains(primKey) ? s + " KEY" : s)
                            .collect(Collectors.joining(", "));

                    String valueFormat = config.getKsql().getFormat();
                    Integer partitions = config.getKsql().getPartition();

                    String kafkaCreate = String.format("""
                    CREATE STREAM %s (
                      %s
                    ) WITH (
                      KAFKA_TOPIC = '%s%s',
                      VALUE_FORMAT = '%s'
                    );""", name, varsNameAndDataTypesWithPK,
                            config.getJdbc().getTopicPrefix(), name,
                            valueFormat, partitions);

                    while (!executor.getKsqlDBQueryExecutor().topicExists(config.getJdbc().getTopicPrefix() + name)){
                        try {
                            sleep(100);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                    return executor.executeAsync("kafka", kafkaCreate)
                            .thenApply(result -> {
                                log.info("Kafka stream created for {}", name);
                                return name;
                            });
                })
                .exceptionally(e -> {
                    log.error("Failed to register Postgres → Kafka → KSQL flow", e);
                    throw new RuntimeException(e);
                });
    }

    private String registerTable(Sql sql, String source, String target) {
        if ("postgresql".equals(source) && "kafka".equals(target)) {
            log.info("registering PostgreSQL select query result as table in Kafka");
            /*try {
                return registerPostgresqlToKafka1(sql).get();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            }*/
            return registerPostgresqlToKafka(sql);
        } else if ("kafka".equals(source) && "postgresql".equals(target)) {
            log.info("registering Kafka select query result as table in PostgreSQL");
            return registerKafkaToPostgresql(sql).join();
        }

        log.error("Send data from source {} to {} is not supported", source, target);
        return null;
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
    public Object execute(SqlQuerey query) throws Exception {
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
        if (query.getJoinTarget().getSystem().equals("postgresql") && query.getTimeout() != null) {
            where += where.isEmpty() ? "WHERE " : " AND ";
            where += String.format("to_timestamp(%s.event_ts / 1000.0) BETWEEN NOW() - INTERVAL '%s seconds' AND  NOW()", query.getJoinSource().getAlias(), query.getTimeout());
        }
        //where = "WHERE bs.book_id = bm.book_id";
        String pollInterval = System.getenv().getOrDefault("POLL_INTERVAL_MS", "5000");
        String join = "JOIN " + fromSource + (query.getJoinTarget().getSystem().contains("kafka") ? " WITHIN " + pollInterval + " MILLISECONDS" : "") + " ON " + query.getJoin().getLeftSource().getAlias()+ "." + query.getJoin().getLeftVar() + " = " + query.getJoin().getRightSource().getAlias()+ "." + query.getJoin().getRightVar();
        String limit = query.getLimit() == null ? "" : "LIMIT " + query.getLimit().toString();
        String sql = String.format("""
                    SELECT %s
                    FROM %s
                    %s %s %s %s;""", select, from, join, where, query.getJoinTarget().getSystem().contains("kafka") ? " EMIT CHANGES" : "", limit).replace("\n"," ");
        //String sql_translated = SqlDialectTranslator.translate(sql, target_side.getSystem());
        String system = query.getJoinTarget().getSystem();
        //System.out.println(sql_translated);
        Object out = null;
        try {
            out = query.getTimeout() == null ? executor.execute(system, sql) : executor.execute(system, sql, query.getTimeout());
        } catch (Exception e) {
            log.error(e.getMessage());
        }
        return out;
    }
}