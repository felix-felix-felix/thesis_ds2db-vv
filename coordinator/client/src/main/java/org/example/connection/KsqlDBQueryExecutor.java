package org.example.connection;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.*;

public class KsqlDBQueryExecutor implements QueryExecutor {

    private static final Logger log = LoggerFactory.getLogger(KsqlDBQueryExecutor.class);
    private final String ksqlUrl;
    private final String websocketUrl;
    private final CloseableHttpClient httpClient;
    private final ObjectMapper objectMapper;

    public KsqlDBQueryExecutor(String host, int port) {
        this.ksqlUrl = "http://" + host + ":" + port;
        this.websocketUrl = "ws://" + host + ":" + port + "/query";
        this.httpClient = HttpClients.createDefault();
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public void connect() {}

    @Override
    public Object execute(String sql) throws ExecutionException {
        String upperSql = sql.trim().toUpperCase(Locale.ROOT);
        if (upperSql.startsWith("SELECT") || upperSql.startsWith("PRINT")) {
            return executeStreamingQuery(sql);
        } else {
            return executeViaHttp(sql);
        }
    }
    private List<Map<String, Object>> executeViaHttp(String sql) throws ExecutionException {
        List<Map<String, Object>> resultList = new ArrayList<>();
        try {
            HttpPost request = new HttpPost(ksqlUrl + "/ksql");
            request.setHeader("Accept", "application/vnd.ksql.v1+json");
            request.setHeader("Content-Type", "application/vnd.ksql.v1+json; charset=utf-8");

            Map<String, Object> requestBody = new LinkedHashMap<>();
            requestBody.put("ksql", sql);
            requestBody.put("streamsProperties", new HashMap<>());


            StringEntity entity = new StringEntity(
                    objectMapper.writeValueAsString(requestBody),
                    ContentType.APPLICATION_JSON
            );
            request.setEntity(entity);

            try (var response = httpClient.execute(request);
                 var reader = new BufferedReader(new InputStreamReader(response.getEntity().getContent()))) {

                StringBuilder responseContent = new StringBuilder();
                String line;
                while ((line = reader.readLine()) != null) {
                    responseContent.append(line);
                }

                JsonNode nodes = objectMapper.readTree(responseContent.toString());

                for (JsonNode node : nodes) {
                    JsonNode topicsNode = node.get("topics");
                    if (topicsNode != null && topicsNode.isArray()) {
                        for (JsonNode topic : topicsNode) {
                            Map<String, Object> topicMap = new LinkedHashMap<>();
                            topicMap.put("name", topic.get("name").asText());

                            JsonNode partitionsNode = topic.get("partitions");
                            topicMap.put("partitions", partitionsNode != null && partitionsNode.isInt() ? partitionsNode.asInt() : null);

                            JsonNode replicationNode = topic.get("replication");
                            topicMap.put("replication", replicationNode != null && replicationNode.isInt() ? replicationNode.asInt() : null);

                            JsonNode replicaInfoNode = topic.get("replicaInfo");
                            if (replicaInfoNode != null && replicaInfoNode.isArray()) {
                                List<Integer> replicas = new ArrayList<>();
                                for (JsonNode rep : replicaInfoNode) {
                                    replicas.add(rep.asInt());
                                }
                                topicMap.put("replicaInfo", replicas);
                            }
                            resultList.add(topicMap);
                        }
                    } else if (node.has("commandStatus")) {
                        Map<String, Object> statusMap = new LinkedHashMap<>();
                        JsonNode cmdStatus = node.get("commandStatus");
                        statusMap.put("status", cmdStatus.get("status").asText());
                        statusMap.put("message", cmdStatus.get("message").asText());
                        resultList.add(statusMap);
                    } else {
                        resultList.add(Map.of("raw", node.toString()));
                    }
                }
            }

        } catch (Exception e) {
            throw new ExecutionException("Failed to execute KSQL admin command via HTTP", e);
        }
        return resultList;
    }

    private List<Map<String, Object>> executeStreamingQuery(String sql) throws ExecutionException {
        List<Map<String, Object>> resultList = new ArrayList<>();
        int rowLimit = 10;
        try {
            HttpPost request = new HttpPost(ksqlUrl + "/query-stream");
            request.setHeader("Accept", "application/vnd.ksqlapi.delimited.v1");
            request.setHeader("Content-Type", "application/vnd.ksql.v1+json");

            String body = """
{
  "ksql": "%s",
  "streamsProperties": {}
}
""".formatted(sql);

            request.setEntity(new StringEntity(body));
            try (var response = httpClient.execute(request);
                 var reader = new BufferedReader(new InputStreamReader(response.getEntity().getContent()))) {
                System.out.println(reader.toString());

                String line;
                int rowCount = 0;
                while ((line = reader.readLine()) != null && rowCount < rowLimit) {

                    System.out.println("line : " + line);
                    if (!line.isBlank()) {
                        try {
                            JsonNode row = objectMapper.readTree(line);
                            if (row.has("row")) {
                                List<Object> columns = new ArrayList<>();
                                for (JsonNode col : row.get("row").get("columns")) {
                                    columns.add(objectMapper.convertValue(col, Object.class));
                                }
                                Map<String, Object> rowMap = new LinkedHashMap<>();
                                for (int i = 0; i < columns.size(); i++) {
                                    rowMap.put("col_" + i, columns.get(i));
                                }
                                resultList.add(rowMap);
                                rowCount++;
                            } else {
                                resultList.add(Map.of("raw", line));
                            }
                        } catch (Exception e) {
                            resultList.add(Map.of("error", "Failed to parse line: " + line));
                        }
                    }
                }
            } catch (SocketTimeoutException | SocketException e) {
                // Handle graceful end of long-lived stream
                System.out.println("Stream closed or timed out.");
            } catch (Exception e) {
                throw new ExecutionException("Failed to execute streaming query", e);
            }

        } catch (Exception e) {
            throw new ExecutionException("Failed to execute streaming query", e);
        }
        return resultList;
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
        try {
            httpClient.close();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    public Connection getConnection() {
        return null;
    }
}
