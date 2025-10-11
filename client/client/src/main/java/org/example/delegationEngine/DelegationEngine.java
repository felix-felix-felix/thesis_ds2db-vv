package org.example.delegationEngine;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

import org.example.conf.Config;
import org.example.connection.Executor;
import org.example.sql.*;
import org.example.util.HashUtil;
import org.example.util.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.lang.Thread.sleep;


public class DelegationEngine {

    private static final Logger log = LoggerFactory.getLogger(DelegationEngine.class);
    private final Config config = new Config();
    private Executor executor;
    private Map<String, List<Pair<String,String>>> cleanUpMapList = new HashMap<>();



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

    private CompletableFuture<String> createStreamKafka(Sql sql, boolean distinct) {
        return CompletableFuture.supplyAsync(() -> {
            String name = "stream_" + HashUtil.hashString("kafka" + sql.toString() + System.nanoTime());
            return name.substring(0, config.getNameLength());
        }, executor.getAsyncPool()).thenCompose(name -> {
            Table stream = sql.getFrom().getFirst();
            String alias = stream.getAlias();
            String sourceStreamWithAlias =
                    stream.getAlias() == null ? stream.getName() : stream.getName() + " AS " + alias;
            String sourceStream = stream.getName();
            String dist = distinct ? "DISTINCT " : "";
            String vars = sql.getSelect().stream()
                    .map(s -> s.getAlias() == null ? s.getName() : s.getName() + " AS " + s.getAlias())
                    .collect(Collectors.joining(", "));

            String varsNameAndDataTypes = executor.getExecutor("kafka")
                    .getDatatypes(sourceStream, sql.getSelectNames(false))
                    .stream()
                    .map(s -> s.getFirst() + " " + DataTypeMap.kafkaDataTypeToPsql(s.getSecond()))
                    .collect(Collectors.joining(", "));

            log.info("vars : {} \n{}", sql.getSelectNames(false), varsNameAndDataTypes);

            assert vars.isEmpty() || !varsNameAndDataTypes.isEmpty();

            String where = sql.getWhere().toString();

            if (sql.getTimeout() != null && false) {
                long now = System.currentTimeMillis();
                long end = (long) (now + (sql.getTimeout()/1000));

                where = where.trim().isEmpty() ? "" : where + " AND ";
                where += alias + ".ROWTIME BETWEEN " + now + " AND " + end;
            }
            where = where.isEmpty() ? "" : " WHERE " + where;

            String limit = sql.getLimit() == null ? "" : " LIMIT " + sql.getLimit();

            Integer partitions = config.getKsql().getPartition();
            String ksqlCreateStream = String.format("""
            CREATE STREAM %s WITH (
              KAFKA_TOPIC='%s',
              VALUE_FORMAT='DELIMITED',
              PARTITIONS=%s
            ) AS
            SELECT
              %s,
              %s.ROWTIME AS event_ts
            FROM %s %s
            %s
            EMIT CHANGES;""",
                    name, name, partitions, vars, stream.getAlias(), sourceStreamWithAlias, sql.getWhereExsits(), where
            );

            return executor.executeAsync("kafka", ksqlCreateStream)
                    .thenApply(result -> {
                        log.info("Kafka stream {} created successfully", name);
                        cleanUpMapList.computeIfAbsent("kafka", k -> new ArrayList<>()).add(new Pair("stream", name));
                        return name;
                    })
                    .exceptionally(ex -> {
                        log.error("Kafka stream creation failed for {}: {}", name, ex.getMessage());
                        throw new RuntimeException(ex);
                    });
        });
    }


    private CompletableFuture<String> registerKafkaToPostgresql(Sql sourceQuery, boolean selective) {
        if (!selective) { return  registerKafkaToPostgresql(sourceQuery); }
        return CompletableFuture.supplyAsync(() -> {
            String table = null;

            String name = sourceQuery.getFrom().getFirst().getName() + "1";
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

            String where = sourceQuery.getWhereExsits();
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
                  %s.ROWTIME AS event_ts
                FROM %s
                %s EMIT CHANGES;""", name, name, partitions, vars, stream.getAlias(), sourceStreamWithAlias, where);

            try {
                executor.executeAsync("kafka", ksqlSelectResultTable)
                        .exceptionally(ex -> { log.error("Kafka execution failed: {}", ex.getMessage()); return null; })
                        .join();
                cleanUpMapList.computeIfAbsent("kafka", k -> new ArrayList<>()).add(new Pair("stream", "stream_" + name));
            } catch (Exception e) {
                log.error("Kafka statement error: {}", e.getMessage());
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
                cleanUpMapList.computeIfAbsent("postgresql", k -> new ArrayList<>()).add(new Pair("foreign table","table_" + name));
            } catch (Exception e) {
                log.error("Postgres error: {}", e.getMessage());
            }

            return "table_" + table;
        }, executor.getAsyncPool());
    }


    private CompletableFuture<String> registerKafkaToPostgresql(Sql sourceQuery) {
        return CompletableFuture.supplyAsync(() -> {
            String table = null;

            String name = sourceQuery.getFrom().getFirst().getName();
            Table stream = sourceQuery.getFrom().getFirst();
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

            String psqlFdwStmt = String.format("""
        CREATE FOREIGN TABLE table_%s (
           %s,
           event_ts BIGINT
        )
        SERVER kafka_server
        OPTIONS (
            topic '%s',
            format 'csv'
        );""", name, varsNameAndDataTypes, name);

            try {
                executor.executeAsync("postgres", psqlFdwStmt)
                        .exceptionally(ex -> { log.error("Postgres FDW creation failed: {}", ex.getMessage()); return null; })
                        .join();
                table = name;
                cleanUpMapList.computeIfAbsent("postgresql", k -> new ArrayList<>()).add(new Pair("foreign table", "table_" + name));
            } catch (Exception e) {
                log.error("Postgres error: {}", e.getMessage());
            }

            return "table_" + table;
        }, executor.getAsyncPool());
    }

    public CompletableFuture<String> createTablePostgres(Sql sql, boolean distinct) {
        return CompletableFuture.supplyAsync(() -> {
                    String name = "table_" + HashUtil.hashString("postgresql" + sql.toString() + System.nanoTime());
                    return name.substring(0, config.getNameLength());
                }, executor.getAsyncPool())
                // 1: Create table in Postgres
                .thenCompose(name -> {
                    if (executor.getExecutor("postgres").tableExists(name)) {
                        log.info("Table {} already exists", name);
                        return CompletableFuture.completedFuture(name);
                    }
                    log.info("Creating table {}", name);
                    String dist = distinct ? "DISTINCT " : "";
                    String select = sql.getSelect().stream()
                            .map(Object::toString)
                            .collect(Collectors.joining(", "));
                    String from = sql.getFrom().getFirst().getName();
                    String alias = sql.getFrom().getFirst().getAlias();
                    String selectWithAlias = sql.getSelect().stream()
                            .map(s->alias + "." + s)
                            .collect(Collectors.joining(", "));
                    List<String> primaryKeys = executor.getExecutor("postgres").getKeys(from);
                    String primaryKey;
                    String varsNameAndDataTypesPsql;
                    String varsNameAndDataTypesWithPK;
                    if (primaryKeys.size() == 1 || sql.getSelect().size() == 1 || distinct) {
                        primaryKey = primaryKeys.get(0);
                        varsNameAndDataTypesPsql = executor.getExecutor("postgres")
                                .getDatatypes(from, sql.getSelectNames(false))
                                .stream()
                                .map(s -> s.getFirst() + " " + DataTypeMap.mapPostgresTypeToSql(s.getSecond()))
                                .collect(Collectors.joining(", "));
                        varsNameAndDataTypesWithPK = Arrays.stream(varsNameAndDataTypesPsql.split(", "))
                                .map(s -> s.contains(primaryKey) ? s + " PRIMARY KEY" : s)
                                .collect(Collectors.joining(", "));
                        if (!varsNameAndDataTypesWithPK.contains("PRIMARY KEY")) {
                            varsNameAndDataTypesWithPK = varsNameAndDataTypesWithPK + " PRIMARY KEY";
                        }
                    } else {
                        primaryKey = ", PRIMARY KEY (" + primaryKeys.stream().collect(Collectors.joining(", ")) + ")";
                        List<String> selectNames = sql.getSelectNames(false);
                        log.debug("Select names : " + selectNames);
                        varsNameAndDataTypesPsql = executor.getExecutor("postgres")
                                .getDatatypes(from, selectNames)
                                .stream()
                                .map(s -> s.getFirst() + " " + DataTypeMap.mapPostgresTypeToSql(s.getSecond()))
                                .collect(Collectors.joining(", "));
                        varsNameAndDataTypesWithPK = varsNameAndDataTypesPsql + (primaryKeys.stream().map(pk -> selectNames.contains(pk)).allMatch(Boolean::booleanValue) ? primaryKey : ", id SERIAL PRIMARY KEY");
                    }
                    log.debug("Select : " + select);
                    log.debug("From : " + from);
                    log.debug("Select with alias " + selectWithAlias);
                    log.debug("varsNameAndDataTypesWithPK : " + varsNameAndDataTypesWithPK);
                    String where = sql.getWhereExsits();
                    if (sql.getWhere() != null && !sql.getWhere().toString().isEmpty()){
                        if (where != null && !where.isEmpty()){
                            where += " AND " + sql.getWhere();
                        } else {
                            where += " WHERE " + sql.getWhere();
                        }
                    }
                    String limit = sql.getLimit() != null ? " LIMIT " + sql.getLimit().toString() : "";
                    String createSql = String.format("CREATE TABLE %s (%s);", name, varsNameAndDataTypesWithPK);
                    cleanUpMapList.computeIfAbsent("postgresql", k -> new ArrayList<>()).add(new Pair<>("table", name));
                    String insertSql = String.format(
                            "INSERT INTO %s (%s) SELECT %s%s FROM %s AS %s %s%s;",
                            name, select, dist, selectWithAlias, from, alias, where, limit
                    );

                    return executor.executeAsync("postgres", createSql)
                            .thenApply(result -> {
                                log.info("Created table {} in PostgreSQL", name);

                                CompletableFuture.runAsync(() -> {
                                    executor.executeAsync("postgres", insertSql)
                                            .thenAccept(v -> log.info("Data inserted into {}", name))
                                            .exceptionally(e -> {
                                                log.error("Insert failed for {}", name, e);
                                                return null;
                                            });
                                });

                                return name;
                            });

                });
    }


    private String registerPostgresqlToKafka(Sql sourceQuery) {
        return registerPostgresqlToKafka(sourceQuery, false, true);
    }
    private String registerPostgresqlToKafka(Sql sourceQuery, boolean selective, boolean stream) {
        String table = null;

        String name = sourceQuery.getFrom().getFirst().getName();
        List<String> primary_keys = executor.getExecutor("postgres").getKeys(name);
        String primaryKey;
        if (primary_keys.size() > 0) {
            primaryKey = primary_keys.getFirst();
        } else {
            stream = true;
            primaryKey = "";
        }

        // Build connector JSON dynamically
        String connectorName = "jdbc_postgres_source_" + name;
        String host = config.getPostgres().getHost();
        host = host.equals("localhost") ? "postgres" : host;
        String port = config.getPostgres().getInternalPort();
        String database = config.getPostgres().getDb();
        String user = config.getPostgres().getUser();
        String password = config.getPostgres().getPassword();
        String topicPrefix = config.getJdbc().getTopicPrefix();
        Integer pollInterval = config.getJdbc().getPollInterval();
        String mode = config.getJdbc().getConnectionMode();
        //name = "books_meta";
        String query = "";
        if (selective) {
            String alias = sourceQuery.getFrom().getFirst().getAlias();
            List<String> selectList = sourceQuery.getSelect().stream().map(s -> s.getName()).collect(Collectors.toList());
            String select = selectList.stream().collect(Collectors.joining(", "));
            sourceQuery.setWhere(null);
            //name = createTablePostgres(sourceQuery, true).join();
            //primaryKey = executor.getExecutor("postgres").getKeys(name).stream().findFirst().get();
            query = "\n\"query\":\"select distinct " + select + " from " + name + " " + alias + ";\",";
            primaryKey  = sourceQuery.getSelect().getFirst().getNameWithoutPrefix();
        } else {
            query = "\"table.whitelist\": \"" + name + "\",";
        }


        String connectorJsonStream = String.format("""
    {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:postgresql://%s:%s/%s",
    "connection.user": "%s",
    "connection.password": "%s",
    "tasks.max": "1",
    %s
    "mode": "%s",
    "topic.prefix": "%s",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": true,
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false"
    }""",
                //connectorName,  // %s 1 - Connector name
                host, port, database,  // %s 2-4 - PostgreSQL host, port, DB name
                user, password,  // %s 5-6 - DB credentials
                //name,  // %s 7 - Table name
                query,
                mode,  // %s 8 - bulk/incrementing/etc.
                topicPrefix + (selective ? name : "")  // %s 9 - Kafka topic prefix
                //pollInterval  // %s 10 - Poll interval in ms
        );

        String connectorJsonTable = String.format("""
    {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:postgresql://%s:%s/%s",
    "connection.user": "%s",
    "connection.password": "%s",
    "tasks.max": "1",
    %s
    "mode": "%s",
    "topic.prefix": "%s",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": true,
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "transforms":"createKey,extractInt",
    "transforms.createKey.type":"org.apache.kafka.connect.transforms.ValueToKey",
    "transforms.createKey.fields":"%s",
    "transforms.extractInt.type":"org.apache.kafka.connect.transforms.ExtractField$Key",
    "transforms.extractInt.field":"%s"
    }""",
                //connectorName,  // %s 1 - Connector name
                host, port, database,  // %s 2-4 - PostgreSQL host, port, DB name
                user, password,  // %s 5-6 - DB credentials
                //name,  // %s 7 - Table name
                query,
                mode,  // %s 8 - bulk/incrementing/etc.
                topicPrefix + (selective ? name : ""),  // %s 9 - Kafka topic prefix
                //pollInterval,  // %s 10 - Poll interval in ms
                primaryKey,
                primaryKey
        );

        try {
            executor.getKsqlDBQueryExecutor().registerKafkaConnector(connectorName, stream ? connectorJsonStream : connectorJsonTable);
            log.info("Kafka Connect registration complete for table: {}", name);
            cleanUpMapList.computeIfAbsent("kafka", k -> new ArrayList<>()).add(new Pair("topic" , connectorName));
        } catch (Exception e) {
            log.error("Failed to register connector: {}", e.getMessage());
            throw new RuntimeException(e);
        }

        List<String> selectList = sourceQuery.getSelectNames(false);
        if (!selectList.contains(primaryKey)) {
            selectList.add(primaryKey);
        }
        String varsNameAndDataTypes = executor.getExecutor("postgres").getDatatypes(name, selectList).stream().map(s-> s.getFirst() + " " +DataTypeMap.kafkaTypeToKsqlCompatible( DataTypeMap.psqlDataTypeToKafka(s.getSecond()))).collect(Collectors.joining(", "));
        String finalPrimaryKey = primaryKey;
        String varsNameAndDataTypesWithPrimeryKey = Arrays.stream(varsNameAndDataTypes.split(", ")).map((s-> s.contains(finalPrimaryKey) ? s + " PRIMARY KEY" : s)).collect(Collectors.joining(", "));
        if (varsNameAndDataTypesWithPrimeryKey.endsWith("PRIMARY KEY") && selectList.size() == 1) {
            varsNameAndDataTypesWithPrimeryKey = varsNameAndDataTypesWithPrimeryKey + ", other INT";
        }
        String valueFormat = config.getKsql().getFormat();
        Integer partitions = config.getKsql().getPartition();

        String kafkaCreate = stream
                ? String.format("""
                CREATE STREAM %s (
                %s
                ) WITH (
                KAFKA_TOPIC = '%s%s',
                VALUE_FORMAT = '%s'
                );""", name, varsNameAndDataTypes, topicPrefix, name, valueFormat, valueFormat, partitions)
                : String.format("""
                CREATE SOURCE TABLE %s (
                %s
                ) WITH (
                KAFKA_TOPIC = '%s%s',
                VALUE_FORMAT = '%s',
                KEY_FORMAT = '%s'
                );""", name, varsNameAndDataTypesWithPrimeryKey, topicPrefix, name, valueFormat, valueFormat, partitions);

        int retries = 1200;
        while (!executor.getKsqlDBQueryExecutor().topicExists(config.getJdbc().getTopicPrefix() + name) && retries-- > 0) {
            try {
                sleep(100);
            } catch (InterruptedException e) {
                log.error(e.getMessage());
                throw new RuntimeException(e);
            }
        }

        try {
            executor.execute("kafka", kafkaCreate);
            table = name;
            cleanUpMapList.computeIfAbsent("kafka", k -> new ArrayList<>()).add(new Pair(stream ? "stream" : "table", name));
        }catch (Exception e){
            log.error(e.getMessage() + (stream ? connectorJsonStream : connectorJsonTable));
        }
        return table;
    }


    private String registerTable(Sql sql, String source, String target, boolean selective, boolean stream) {
        if ("postgresql".equals(source) && "kafka".equals(target)) {
            log.info("registering PostgreSQL select query result as table in Kafka");
            return registerPostgresqlToKafka(sql, selective, stream);
        } else if ("kafka".equals(source) && "postgresql".equals(target)) {
            log.info("registering Kafka select query result as table in PostgreSQL");
            return registerKafkaToPostgresql(sql, selective).join();
        }

        log.error("Send data from source {} to {} is not supported", source, target);
        return null;
    }


    private String semiJoin(SqlQuerey sql) {
        Table source = sql.getJoinSource();
        Table target = sql.getJoinTarget();
        log.info("registering {} to {} via semiJoin", source, target);
        // fetch join key that will be send
        Variable key_target = sql.getJoin().getVar(target);
        if (key_target == null) {
            throw new RuntimeException("Join variable not found for " + target);
        }
        Variable key_source = sql.getJoin().getVar(source);
        if (key_source == null) {
            throw new RuntimeException("Join variable not found for " + source);
        }

        Table finalTarget = target;
        Subquery subquery = sql.getSubquery().stream()
                .filter(s -> s.getSource().getSystem().equals(finalTarget.getSystem()))
                .findFirst()
                .orElse(null);
        Sql registerKeys = null;
        if (subquery != null) {
            Integer limit = subquery.getLimit();
            if (limit != null) {
                registerKeys = new Subquery(target, List.of(key_target), subquery.getWhere(), limit);
            } else {
                registerKeys = new Subquery(target, List.of(key_target), subquery.getWhere());
            }
        }

        String table = registerTable(registerKeys, target.getSystem(), source.getSystem(), true, false);
        log.debug("sended key {} from {} to {} as table {}", key_source, target.getName(), source.getName(), table);
        Table finalSource = source;
        Subquery subquery2 = sql.getSubquery().stream()
                .filter(s -> s.getSource().getSystem().equals(finalSource.getSystem()))
                .findFirst()
                .orElse(null);
        SemiJoinTable createTable = null;
        Subquery registerTable = null;
        if (subquery2 != null) {
            Integer limit = subquery2.getLimit();

            if (limit != null) {
                registerTable = new Subquery(source, subquery2.getSelect(), subquery2.getWhere(), limit);
            } else {
                registerTable = new Subquery(source, subquery2.getSelect(), subquery2.getWhere());
 }
            target = new Table(target.getSystem(), target.getDb(), table, target.getAlias());
            createTable = new SemiJoinTable(source, target, key_source, key_target, subquery2.getSelect(),subquery2.getWhere());
        }

        String table2 = registerSemiJoin(createTable).join();
        sql.replaceTableName(source.getName(), table2);
        String table3 = registerTable(registerTable, source.getSystem(), target.getSystem(), false, false);
        if (table == null) {
            throw new RuntimeException("register foreign key to other table failed");
        }
        source = new Table(source.getSystem(), source.getDb(), table, target.getAlias());
        target = new Table(target.getSystem(), target.getDb(), table3, source.getAlias());
        return table3;
    }

    public CompletableFuture<String> registerSemiJoin(SemiJoinTable sql) {
        log.debug("registering source {} SemiJoin {}",  sql.getSource(), sql);
        return switch (sql.getSource()) {
            case "postgresql" -> createTablePostgres(sql, true);
            case "postgres" -> createTablePostgres(sql, true);
            case "kafka" -> createStreamKafka(sql, true);
            default -> null;
        };
    }
    public List<Pair<Table, CompletableFuture<String>>> executeSubqueries(SqlQuerey sql) {
        return sql.getSubquery().stream()
                .map(s -> switch (s.getSource().getSystem()) {
                    case "postgresql" -> new Pair<>(s.getSource(), createTablePostgres(s, false));
                    case "postgres" -> new Pair<>(s.getSource(), createTablePostgres(s, false));
                    case "psql" -> new Pair<>(s.getSource(), createTablePostgres(s, false));
                    case "kafka"     -> new Pair<>(s.getSource(), createStreamKafka(s, false));
                    case "ksql"     -> new Pair<>(s.getSource(), createStreamKafka(s, false));
                    default          -> throw new IllegalStateException(
                            "Unexpected value: " + s.getSource().getSystem());
                })
                .toList();
    }

    public CompletableFuture<SqlQuerey> executeSubqueries1(SqlQuerey sql) {
        List<Pair<Table, CompletableFuture<String>>> futures = sql.getSubquery().stream()
                .map(s -> switch (s.getSource().getSystem()) {
                    case "postgresql" -> new Pair<>(s.getSource(), createTablePostgres(s, false));
                    case "postgres" -> new Pair<>(s.getSource(), createTablePostgres(s, false));
                    case "psql" -> new Pair<>(s.getSource(), createTablePostgres(s, false));
                    case "kafka"     -> new Pair<>(s.getSource(), createStreamKafka(s, false));
                    case "ksql"     -> new Pair<>(s.getSource(), createStreamKafka(s, false));
                    default          -> throw new IllegalStateException(
                            "Unexpected value: " + s.getSource().getSystem());
                })
                .toList();

        return CompletableFuture.allOf(futures.stream()
                        .map(Pair::getSecond)
                        .toArray(CompletableFuture[]::new))
                .thenApply(v -> {
                    futures.forEach(p -> {
                        String name = p.getSecond().join();
                        Table table = p.getFirst();
                        sql.replaceTableName(table, name);
                    });
                    return sql;
                });
    }


    public Object execute1(SqlQuerey query) throws Exception {
        // A
        List<Table> tables = query.getFrom();
        for (Table table : tables) {
            log.debug("system {} table name {}", table.getSystem(), table.getName());
        }
        boolean empty = tables.stream().anyMatch(t -> executor.getExecutor(t.getSystem()).tableCount(t.getName()) == 0);
        if (empty) {
            return List.of();
        }
        // B
        String tableName = null;
        if (query.isSemiJoin()) {
            tableName = semiJoin(query);
            log.info("semi join query result as table in semi join" + query);
        } else {
            List<Subquery> subqueries = query.getSubquery();
            String sourceSystem = query.getJoinSource().getSystem();
            Subquery subquery = subqueries.stream()
                    .filter(s -> s.getSource().getSystem().equals(sourceSystem))
                    .findFirst()
                    .orElse(null);

            log.debug("subquery {} {}", subquery, query);
            tableName = registerTable(subquery, query.getJoinSource().getSystem(), query.getJoinTarget().getSystem(), false, true);
        }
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
        if (where.equals("WHERE ")) { where = "";}
        //where = "WHERE bs.book_id = bm.book_id";
        String pollInterval = System.getenv().getOrDefault("POLL_INTERVAL_MS", "5000");
        String join = "JOIN " + fromSource +  (query.getJoinTarget().getSystem().contains("kafka") ? " WITHIN " + pollInterval + " MILLISECONDS" : "") + " ON " + query.getJoin().getLeftSource().getAlias()+ "." + query.getJoin().getLeftVar() + " = " + query.getJoin().getRightSource().getAlias()+ "." + query.getJoin().getRightVar();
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
        // run a und b parallel, if a is empty return empty list else wait for b and return out
        return out;
    }

    public Object execute(SqlQuerey query) throws Exception {
        long start = System.currentTimeMillis();
        List<Table> tables = query.getFrom();

        CompletableFuture<Boolean> emptyCheck = CompletableFuture.supplyAsync(() ->
                tables.stream().anyMatch(t -> executor.getExecutor(t.getSystem()).tableCount(t.getName()) == 0)
        );

        CompletableFuture<Object> queryExecution = CompletableFuture.supplyAsync(() -> {
            try {
                String tableName;
                if (query.isSemiJoin()) {
                    tableName = semiJoin(query);
                    log.info("semi join query result as table in semi join " + query);
                } else {
                    List<Subquery> subqueries = query.getSubquery();
                    String sourceSystem = query.getJoinSource().getSystem();
                    Subquery subquery = subqueries.stream()
                            .filter(s -> s.getSource().getSystem().equals(sourceSystem))
                            .findFirst()
                            .orElse(null);

                    log.debug("subquery {} {}", subquery, query);
                    tableName = registerTable(subquery, query.getJoinSource().getSystem(), query.getJoinTarget().getSystem(), false, false);
                }
                log.info("Registering table took {} ms", System.currentTimeMillis() - start);
                if (tableName == null || tableName.isEmpty()) {
                    throw new RuntimeException("Send tables failed");
                }

                String select = String.join(", ", query.getSelectNames(true));
                String fromTargetAlias = query.getJoinTarget().getAlias();
                String fromTarget = query.getJoinTarget().getName() + (fromTargetAlias.isEmpty() ? "" : " AS " + fromTargetAlias);
                String fromSourceAlias = query.getJoinSource().getAlias();
                String fromSource = tableName + (fromSourceAlias == null || fromSourceAlias.isEmpty() ? "" : " AS " + fromSourceAlias);

                String from = fromTarget;
                String where = (!query.getWhere(true).trim().isEmpty()) ? "WHERE " + query.getWhere(true) : "";
                if (query.getJoinTarget().getSystem().equals("postgresql") && query.getTimeout() != null) {
                    where += where.trim().isEmpty() ? "WHERE " : " AND ";
                    where += String.format(
                            "to_timestamp(%s.event_ts / 1000.0) BETWEEN NOW() - INTERVAL '%s seconds' AND NOW()",
                            query.getJoinSource().getAlias(),
                            query.getTimeout()
                    );
                }
                if (where.equals("WHERE ")) { where = ""; }

                String pollInterval = System.getenv().getOrDefault("POLL_INTERVAL_MS", "5000");
                String join = "JOIN " + fromSource +
                        /*(query.getJoinTarget().getSystem().contains("kafka") ? " WITHIN " + pollInterval + " MILLISECONDS" : "") +*/
                        " ON " + query.getJoin().getLeftSource().getAlias() + "." + query.getJoin().getLeftVar() +
                        " = " + query.getJoin().getRightSource().getAlias() + "." + query.getJoin().getRightVar();

                String limit = query.getLimit() == null ? "" : "LIMIT " + query.getLimit();
                String sql = String.format(
                        "SELECT %s FROM %s %s %s %s %s;",
                        select,
                        from,
                        join,
                        where,
                        query.getJoinTarget().getSystem().contains("kafka") ? "EMIT CHANGES" : "",
                        limit
                ).replace("\n", " ");

                String system = query.getJoinTarget().getSystem();
                long select_start = System.currentTimeMillis();
                Object out = query.getTimeout() == null ? executor.execute(system, sql) : executor.execute(system, sql, query.getTimeout());
                log.info("select execution time {} ms", System.currentTimeMillis() - select_start);
                return out;
            } catch (Exception e) {
                log.error(e.getMessage(), e);
                return null;
            }
        });

        // if any source is empty imedatly retun empty result
        if (emptyCheck.get()) {
            return List.of();
        }

        /*
        queryExecution.whenCompleteAsync((result, throwable) -> {
            try {
                log.info("Query execution completed — triggering cleanup in background...");
                cleanUp();
            } catch (Exception e) {
                log.error("Cleanup failed after query: {}", e.getMessage(), e);
            }
        });*/

        return queryExecution.get();
    }

    public void cleanUp() {
        if (cleanUpMapList == null || cleanUpMapList.isEmpty()) {
            log.info("No cleanup entries found — skipping cleanup.");
            return;
        }

        for (Map.Entry<String, List<Pair<String, String>>> entry : cleanUpMapList.entrySet()) {
            String executorName = entry.getKey();
            List<Pair<String, String>> objects = entry.getValue();

            for (int i = objects.size() - 1; i >= 0; i--) {
                Pair<String, String> obj = objects.get(i);
                String type = obj.getFirst();
                String name = obj.getSecond();

                try {
                    switch (executorName.toLowerCase()) {
                        case "kafka" -> {
                            switch (type.toLowerCase()) {
                                case "stream" -> {
                                    String sql = "DROP STREAM IF EXISTS " + name + " DELETE TOPIC;";
                                    log.info("Cleaning up Kafka stream: {}", name);
                                    executor.execute("kafka", sql);
                                }
                                case "table" -> {
                                    String sql = "DROP TABLE IF EXISTS " + name + " DELETE TOPIC;";
                                    log.info("Cleaning up Kafka table: {}", name);
                                    //executor.execute("kafka", sql);
                                }
                                case "topic" -> {
                                    executor.getKsqlDBQueryExecutor().deleteKafkaConnector(name);
                                    log.info("Kafka topic '{}' marked for cleanup — handled by stream/table drop.", name);
                                }
                                default -> log.warn("Unknown Kafka object type '{}' for '{}'", type, name);
                            }
                        }

                        case "postgresql" -> {
                            switch (type.toLowerCase()) {
                                case "foreign table" -> {
                                    String sql = "DROP FOREIGN TABLE IF EXISTS " + name + " CASCADE;";
                                    log.info("Cleaning up PostgreSQL foreign table: {}", name);
                                    executor.execute("postgresql", sql);
                                }
                                case "table" -> {
                                    String sql = "DROP TABLE IF EXISTS " + name + " CASCADE;";
                                    log.info("Cleaning up PostgreSQL table: {}", name);
                                    executor.execute("postgresql", sql);
                                }
                                default -> log.warn("Unknown PostgreSQL object type '{}' for '{}'", type, name);
                            }
                        }

                        default -> log.warn("Unknown executor system '{}'", executorName);
                    }

                } catch (Exception e) {
                    log.error("Failed to drop {} {} '{}': {}", executorName, type, name, e.getMessage(), e);
                }
            }
        }

        log.info("Cleanup complete.");
        cleanUpMapList = new HashMap<>();
    }

}