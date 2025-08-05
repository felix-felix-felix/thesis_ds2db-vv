package org.example.connection;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.ksql.api.client.*;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.example.util.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

public class KsqlDBQueryExecutor implements QueryExecutor {

    private static final Logger log = LoggerFactory.getLogger(KsqlDBQueryExecutor.class);

    private final String host;
    private final int port;
    private final String ksqlUrl;
    private final CloseableHttpClient httpClient;
    private final ObjectMapper objectMapper;
    private Map<String, Object> properties = new HashMap<>();
    private Client client;

    public KsqlDBQueryExecutor(String host, int port) {
        this.host = host;
        this.port = port;
        this.ksqlUrl = "http://" + host + ":" + port;
        this.httpClient = HttpClients.createDefault();
        this.objectMapper = new ObjectMapper();

         this.properties = Collections.singletonMap(
                "auto.offset.reset", "earliest"
        );
    }

    @Override
    public void connect() {
        if (client == null) {
            ClientOptions options = ClientOptions.create()
                    .setHost(host)
                    .setPort(port);
            client = Client.create(options);
        }
    }

    @Override
    public Object execute(String sql) throws ExecutionException {
        connect();
        try {
            String upperSql = sql.trim().toUpperCase(Locale.ROOT);
            if (upperSql.startsWith("SELECT") || upperSql.startsWith("PRINT")) {
                return executeStreamingQuery(sql);
            } else {
                return executeStatement(sql);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ExecutionException("Interrupted while executing: " + sql, e);
        }
    }

    private ExecuteStatementResult executeStatement(String sql) throws ExecutionException, InterruptedException {
        log.info("Executing statement: " + sql);
        CompletableFuture<ExecuteStatementResult> result = client.executeStatement(sql, properties);
        return result.get();

    }

    private BatchedQueryResult executeStreamingQuery(String sql) throws ExecutionException, InterruptedException {

        log.info("Executing streaming query: " + sql);
        List<Map<String, Object>> results = new ArrayList<>();
        BatchedQueryResult result = client.executeQuery(sql, properties);
        return result;
    }


    @Override
    public List<String> getKeys(String table) {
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

    @Override
    public List<Pair<String, String>> getDatatypes(String table, List<String> variables) {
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
    }
    public List<Map<String, Object>> registerKafkaConnector(String connectorJson) throws ExecutionException {
        List<Map<String, Object>> resultList = new ArrayList<>();
        try {
            HttpPost request = new HttpPost(ksqlUrl.replace(":8088", ":8083") + "/connectors");
            request.setHeader("Content-Type", "application/json");

            StringEntity entity = new StringEntity(connectorJson, ContentType.APPLICATION_JSON);
            request.setEntity(entity);

            try (var response = httpClient.execute(request);
                 var reader = new BufferedReader(new InputStreamReader(response.getEntity().getContent()))) {

                StringBuilder responseContent = new StringBuilder();
                String line;
                while ((line = reader.readLine()) != null) {
                    responseContent.append(line);
                }

                JsonNode jsonNode = objectMapper.readTree(responseContent.toString());
                resultList.add(Map.of("response", jsonNode.toString()));
            }

        } catch (Exception e) {
            throw new ExecutionException("Failed to register Kafka connector", e);
        }

        return resultList;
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
    }

    @Override
    public java.sql.Connection getConnection() {
        return null;
    }
}
