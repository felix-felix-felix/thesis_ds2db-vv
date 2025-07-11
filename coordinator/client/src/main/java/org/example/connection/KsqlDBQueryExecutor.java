package org.example.connection;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.core5.http.io.entity.StringEntity;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.sql.Connection;
import java.util.*;
import java.util.concurrent.*;

public class KsqlDBQueryExecutor implements QueryExecutor {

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
            Object o = null;
            return o;
        } else {
            return executeViaHttp(sql);
        }
    }

    private List<Map<String, Object>> executeViaHttp(String sql) throws ExecutionException {
        List<Map<String, Object>> resultList = new ArrayList<>();
        try {
            HttpPost request = new HttpPost(ksqlUrl + "/ksql");
            request.setHeader("Accept", "application/vnd.ksql.v1+json");

            String body = """
            {
              "ksql": "%s",
              "streamsProperties": {}
            }
            """.formatted(sql);

            request.setEntity(new StringEntity(body));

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
                        //System.out.println(node.toString());
                    }
                }
            }

        } catch (Exception e) {
            throw new ExecutionException("Failed to execute KSQL admin command via HTTP", e);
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
