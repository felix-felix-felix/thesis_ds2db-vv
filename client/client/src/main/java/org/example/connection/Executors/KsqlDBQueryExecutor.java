package org.example.connection.Executors;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import io.confluent.ksql.api.client.exception.KsqlClientException;
import org.apache.hc.client5.http.classic.methods.HttpDelete;
import org.example.conf.Config;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.ksql.api.client.*;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpPut;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.example.util.Pair;
import org.example.util.PrintOutput;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class KsqlDBQueryExecutor implements QueryExecutor {

    private static final Logger log = LoggerFactory.getLogger(KsqlDBQueryExecutor.class);

    private final String host;
    private final int port;
    private final String ksqlUrl;
    private final CloseableHttpClient httpClient;
    private final ObjectMapper objectMapper;
    private Map<String, Object> properties;
    private Set<String> availableTopics;
    private Client client;
    private final Config config = new Config();
    private boolean connected = false;

    public KsqlDBQueryExecutor() {
        Config.KsqlDbConfig ksqlConfig = config.getKsql();
        this.host = ksqlConfig.getHost();
        this.port = ksqlConfig.getPort();
        this.ksqlUrl = "http://" + host + ":" + port;
        this.httpClient = HttpClients.createDefault();
        this.objectMapper = new ObjectMapper();

         this.properties = Collections.singletonMap(
               "auto.offset.reset", ksqlConfig.getOffset()
        );
    }
    public KsqlDBQueryExecutor(String host, int port, String offset) {
        this.host = host;
        this.port = port;
        this.ksqlUrl = "http://" + host + ":" + port;
        this.httpClient = HttpClients.createDefault();
        this.objectMapper = new ObjectMapper();
        this.properties = Collections.singletonMap(
                "auto.offset.reset", offset
        );
    }

    public void putProperties(String key, Object value) {
        Map<String, Object> newProps = new HashMap<>(this.properties);
        newProps.put(key, value);
        this.properties = newProps;
    }

    @Override
    public void connect() {
        if (client == null) {
            ClientOptions options = ClientOptions.create()
                    .setHost(host)
                    .setPort(port);
            client = Client.create(options);
        }
        connected = true;
    }

    @Override
    public Object execute(String sql) {
        if (!connected) {
            connect();
        }
        try {
            String upperSql = sql.trim().toUpperCase(Locale.ROOT);
            if (upperSql.startsWith("SELECT") || upperSql.startsWith("PRINT")) {
                return executeStreamingQuery(sql);
            } else {
                return executeStatement(sql);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("KsqlDB query interrupted", e);
        } catch (ExecutionException e) {
            log.error("KsqlDB query failed", e);
        } catch (TimeoutException e) {
            log.error("KsqlDB query timed out", e);
        }
        return null;
    }
    public Object execute(String sql, Float timeout)  {
        if (!connected) {
            connect();
        }
        if (timeout == null || timeout <= 0){
            return execute(sql);
        }
        log.info("Executing: " + sql + " with timeout: " + timeout);
        connect();
        try {
            String upperSql = sql.trim().toUpperCase(Locale.ROOT);
            if (upperSql.startsWith("SELECT") || upperSql.startsWith("PRINT")) {
                return executeStreamingQueryWithHardTimeout(sql, timeout);
            } else {
                return executeStatement(sql);
            }
        } catch (TimeoutException e) {
            log.error("KsqlDB query timeout", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while executing: " + sql, e);
        } catch (ExecutionException e) {
            log.error("Execution exception while executing: " + sql, e);
        }
        return null;
    }

    private ExecuteStatementResult executeStatement(String sql) throws ExecutionException, InterruptedException, TimeoutException {
        log.info("Executing statement: " + sql);
        CompletableFuture<ExecuteStatementResult> result = client.executeStatement(sql, properties);
        return sql.trim().startsWith("DROP") ? result.get(60, TimeUnit.SECONDS) : result.get();
    }

    private List<Row> executeStreamingQueryWithHardTimeout(String sql, float timeoutSeconds) {
        List<Row> result = new ArrayList<>();
        long timeoutMillis = (long) (timeoutSeconds * 1000);
        long hardTimeoutMillis = timeoutMillis + 10000;

        ExecutorService executor = Executors.newSingleThreadExecutor();
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

        Future<List<Row>> future = executor.submit(() -> executeStreamingQuery(sql, timeoutSeconds));

        scheduler.schedule(() -> {
            if (!future.isDone()) {
                log.warn("Hard timeout reached — attempting to cancel streaming query");
                future.cancel(true);
            }
        }, hardTimeoutMillis, TimeUnit.MILLISECONDS);

        try {
            result = future.get(hardTimeoutMillis + 1000, TimeUnit.MILLISECONDS);
        } catch (CancellationException e) {
            log.warn("Streaming query was cancelled due to hard timeout");
            result = new ArrayList<>();
        } catch (TimeoutException | InterruptedException | ExecutionException e) {
            log.warn("Query terminated due to hard timeout or exception: {}", e.getMessage());
            result = new ArrayList<>();
        } finally {
            scheduler.shutdownNow();
            executor.shutdownNow();
        }

        return result;
    }


    private List<Row> executeStreamingQuery(String sql, float timeout)
            throws ExecutionException, InterruptedException {
        List<Row> collectedRows = new ArrayList<>();
        long timeoutMillis = (long) (1000 * timeout);
        long startTime = System.currentTimeMillis();
        StreamedQueryResult streamedQueryResult = client.streamQuery(sql, properties).get();
        try  {
            while (System.currentTimeMillis() - startTime < timeoutMillis) {
                long remainingTime = timeoutMillis - (System.currentTimeMillis() - startTime);
                if (remainingTime <= 0) break;
                Row row = streamedQueryResult.poll();
                if (row != null) {
                    collectedRows.add(row);
                } else {
                    break;
                }
            }
        } finally {
            String queryId = streamedQueryResult.queryID();
            client.terminatePushQuery(queryId).get();
        }
        return collectedRows;
    }


    public class RowSubscriber implements Subscriber<Row> {
        /*
        source : https://docs.confluent.io/platform/current/ksqldb/developer-guide/java-client/java-client.html
         */
        private Subscription subscription;
        private List<Row> collectedRows;

        public RowSubscriber(List<Row> rows) {
            this.collectedRows = rows;
        }

        @Override
        public synchronized void onSubscribe(Subscription subscription) {
            System.out.println("Subscriber is subscribed.");
            this.subscription = subscription;

            // Request the first row
            subscription.request(1);
        }

        @Override
        public synchronized void onNext(Row row) {
            System.out.println("Received a row!");
            System.out.println("Row: " + row.values());
            collectedRows.add(row);
            // Request the next row
            subscription.request(1);
        }

        @Override
        public synchronized void onError(Throwable t) {
            System.out.println("Received an error: " + t);
        }

        @Override
        public synchronized void onComplete() {
            System.out.println("Query has ended.");
        }
    }


    private List<Row> executeStreamingQuery(String sql) throws ExecutionException, InterruptedException {
        log.info("Executing streaming query: " + sql);
        BatchedQueryResult result = client.executeQuery(sql, properties);
        return result.get();
    }


    @Override
    public List<String> getKeys(String table) {
        if (!connected) {
            connect();
        }
        String request = String.format("""
        {
            "ksql": "DESCRIBE %s;",
            "streamsProperties": {}
        }
        """, table);

        HttpPost post = new HttpPost(ksqlUrl + "/ksql");
        post.setHeader("Content-Type", "application/json");
        post.setEntity(new StringEntity(request, StandardCharsets.UTF_8));

        try (CloseableHttpResponse response = httpClient.execute(post)) {
            JsonNode root = objectMapper.readTree(response.getEntity().getContent());
            JsonNode desc = root.get(0).get("sourceDescription");

            List<String> keys = new ArrayList<>();
            if (desc.has("key")) {
                JsonNode keyField = desc.get("key");
                if (keyField != null && keyField.has("name")) {
                    keys.add(keyField.get("name").asText());
                }
            }
            return keys;
        } catch (IOException e) {
            log.error("Failed to get keys for table: {}", table, e);
            throw new RuntimeException("KSQL getKeys failed", e);
        }
    }
/*requested
    @Override
    public List<Pair<String, String>> getDatatypes(String table, List<String> variables) {
        if (!connected) {
            connect();
        }
        String request = String.format("""
    {
        "ksql": "DESCRIBE %s;",
        "streamsProperties": {}
    }
    """, table);

        HttpPost post = new HttpPost(ksqlUrl + "/ksql");
        post.setHeader("Content-Type", "application/json");
        post.setEntity(new StringEntity(request, StandardCharsets.UTF_8));

        try (CloseableHttpResponse response = httpClient.execute(post)) {
            JsonNode root = objectMapper.readTree(response.getEntity().getContent());

            JsonNode fields = root.get(0)
                    .get("sourceDescription")
                    .get("fields");

            Map<String, String> fieldTypeMap = new HashMap<>();
            for (JsonNode field : fields) {
                String name = field.get("name").asText();
                String type = field.get("schema").get("type").asText();
                fieldTypeMap.put(name.toLowerCase(), type);
            }

            List<Pair<String, String>> result = new ArrayList<>();
            for (String var : variables) {
                String type = fieldTypeMap.get(var.toLowerCase());
                if (type != null) {
                    result.add(new Pair<>(var, type));
                }
            }

            return result;

        } catch (IOException e) {
            log.error("Failed to get datatypes for table: {}", table, e);
            throw new RuntimeException("KSQL getDatatypes failed", e);
        }
    }*/
@Override
public List<Pair<String, String>> getDatatypes(String table, List<String> variables) {
    if (!connected) {
        connect();
    }
    String request = String.format("""
    {
        "ksql": "DESCRIBE %s;",
        "streamsProperties": {}
    }
    """, table);

    HttpPost post = new HttpPost(ksqlUrl + "/ksql");
    post.setHeader("Content-Type", "application/json");
    post.setEntity(new StringEntity(request, StandardCharsets.UTF_8));

    try (CloseableHttpResponse response = httpClient.execute(post)) {
        JsonNode root = objectMapper.readTree(response.getEntity().getContent());

        JsonNode fields = root.get(0)
                .get("sourceDescription")
                .get("fields");

        List<Pair<String, String>> result = new ArrayList<>();
        for (JsonNode field : fields) {
            String name = field.get("name").asText();
            String type = field.get("schema").get("type").asText();

            // only keep if in requested variables
            if (variables == null || variables.isEmpty() ||
                    variables.stream().anyMatch(v -> v.equalsIgnoreCase(name))) {
                result.add(new Pair<>(name, type));
            }
        }

        return result;

    } catch (IOException e) {
        log.error("Failed to get datatypes for table: {}", table, e);
        throw new RuntimeException("KSQL getDatatypes failed", e);
    }
}

    public List<Map<String, Object>> registerKafkaConnector(String connectorName, String connectorJson) throws ExecutionException {
        if (!connected) {
            connect();
        }
        List<Map<String, Object>> resultList = new ArrayList<>();
        try {
            // Build PUT request to update connector config
            String host = config.getKafkaConnect().getHost();
            Integer port = config.getKafkaConnect().getPort();
            String connectorUrl = "http://" +  host + ":" + port.toString() + "/connectors/" + connectorName + "/config";
            HttpPut request = new HttpPut(connectorUrl);
            request.setHeader("Content-Type", "application/json");
            request.setEntity(new StringEntity(connectorJson, ContentType.APPLICATION_JSON));


            try (var response = httpClient.execute(request);
                 var reader = new BufferedReader(new InputStreamReader(response.getEntity().getContent()))) {

                StringBuilder responseContent = new StringBuilder();
                String line;
                while ((line = reader.readLine()) != null) {
                    responseContent.append(line);
                }

                JsonNode responseJson = objectMapper.readTree(responseContent.toString());
                resultList.add(Map.of("update_response", responseJson.toString()));
            }  catch (JsonMappingException e) {
                throw new RuntimeException(e);
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }

        } catch (Exception e) {
            throw new ExecutionException("Failed to register or check Kafka connector", e);
        }


        return resultList;
    }
    public void deleteKafkaConnector(String connectorName) throws IOException {
        String host = config.getKafkaConnect().getHost();
        Integer port = config.getKafkaConnect().getPort();
        String url = "http://" + host + ":" + port + "/connectors/" + connectorName;

        HttpDelete request = new HttpDelete(url);
        try (var response = httpClient.execute(request)) {
            int status = response.getCode();
            log.info("Delete connector response: " + status);
        } catch (Exception e) {
            log.error("Failed to delete connector response: {}", e.getMessage());
        }
    }


    public boolean tableExists(String tableName) {
        if (!connected) {
            connect();
        }
        try {
            List<TableInfo> tables = client.listTables().get();

            return tables.stream()
                    .anyMatch(t -> t.getName().equalsIgnoreCase(tableName));
        } catch (Exception e) {
            log.error("Failed to check if table exists in ksqlDB: {}", tableName, e);
            return false;
        }
    }


    public boolean topicExists(String name) {
        try {
                var topics = client.listTopics().get();
                availableTopics = topics.stream().map(TopicInfo::getName).collect(Collectors.toSet());
                log.debug("Available topics: " + availableTopics);
            return availableTopics.contains(name);
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException("Failed to check topic existence for: " + name, e);
        }
    }

    @Override
    public int tableCount(String table) {
        if (!connected) {
            connect();
        }

        String request = String.format("""
    {
        "ksql": "DESCRIBE %s;",
        "streamsProperties": {}
    }
    """, table);

        HttpPost post = new HttpPost(ksqlUrl + "/ksql");
        post.setHeader("Content-Type", "application/json");
        post.setEntity(new StringEntity(request, StandardCharsets.UTF_8));

        try (CloseableHttpResponse response = httpClient.execute(post)) {
            JsonNode root = objectMapper.readTree(response.getEntity().getContent());

            JsonNode sourceDesc = root.get(0).get("sourceDescription");
            if (sourceDesc != null && sourceDesc.has("fields") && sourceDesc.get("fields").size() > 0) {
                return 1;
            }
        } catch (Exception e) {
            System.err.println("Failed to describe table: " + e.getMessage());
        }

        return 0;
    }


    @Override
    public void close() {
        if (client != null) {
            client.close();
        }
        try {
            httpClient.close();
        } catch (Exception e) {
            log.warn("Failed to close HttpClient", e);
        }
        connected = false;
    }

    @Override
    public java.sql.Connection getConnection() {
        return null;
    }

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        KsqlDBQueryExecutor executor = new KsqlDBQueryExecutor();
        executor.connect();
        String connectorName = System.getenv().getOrDefault("CONNECTOR_NAME", "jdbc_postgres_source");
        String host = System.getenv().getOrDefault("DB_HOST", "postgres");
        String port = System.getenv().getOrDefault("DB_PORT", "5432");
        String database = System.getenv().getOrDefault("DB_NAME", "pgdb");
        String user = System.getenv().getOrDefault("DB_USER", "postgres");
        String password = System.getenv().getOrDefault("DB_PASSWORD", "postgres");
        String topicPrefix = System.getenv().getOrDefault("TOPIC_PREFIX", "jdbc-");
        String pollInterval = System.getenv().getOrDefault("POLL_INTERVAL_MS", "5000");
        String mode = System.getenv().getOrDefault("CONNECT_MODE", "incrementing");
        String name = "random_data";
        String primaryKey = "id";
        String connectorJson = String.format("""
    {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "connection.url": "jdbc:postgresql://%s:%s/%s",
    "connection.user": "%s",
    "connection.password": "%s",
    "table.whitelist": "%s",
    "mode": "%s",
    "query": "SELECT id FROM random_data WHERE cond1 = 1",
    "incrementing.column.name": "%s",
    "topic.prefix": "%s",
    "poll.interval.ms": "%s",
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
                host, port, database,
                user, password,
                name,
                mode,
                primaryKey,
                topicPrefix,
                pollInterval,
                primaryKey,
                primaryKey
        );
        executor.registerKafkaConnector(connectorName, connectorJson);
        while (!executor.topicExists(topicPrefix+name)) {
            try {
            Thread.sleep(Integer.parseInt(pollInterval));
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
        executor.execute("""
                CREATE OR REPLACE TABLE table_1 (
                  id INT PRIMARY KEY,
                  date BIGINT,
                  data STRING,
                  cond1 INT,
                  cond2 INT,
                  cond3 INT,
                  cond4 INT
                ) WITH (
                  KAFKA_TOPIC = 'jdbc-random_data',
                  VALUE_FORMAT = 'JSON',
                  KEY_FORMAT = 'JSON'
                );
                """);
        //executor.execute("CREATE OR REPLACE TABLE table_2 AS SELECT * FROM table_1 EMIT CHANGES;");
        String sql = "SELECT * FROM table_1 EMIT CHANGES LIMIT 10;";
        PrintOutput.printResult(executor.execute(sql));
        executor.close();
    }

}

