package org.example.connection.Executors;

import org.example.util.Logger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hc.client5.http.classic.methods.*;
import org.apache.hc.client5.http.impl.classic.*;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.example.util.Pair;

import java.io.IOException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.util.List;

public class FlinkQueryExecutor implements QueryExecutor {

    private final String sqlGatewayUrl;
    private final ObjectMapper objectMapper;
    private final CloseableHttpClient httpClient;
    private String sessionId;

    public FlinkQueryExecutor() {
        this(null);
    }

    public FlinkQueryExecutor(String sessionId) {
        String host = System.getenv().getOrDefault("SQL_CLIENT_HOST", "localhost");
        String port = System.getenv().getOrDefault("SQL_CLIENT_PORT", "8083");
        this.sqlGatewayUrl = String.format("http://%s:%s", host, port);
        this.objectMapper = new ObjectMapper();
        this.httpClient = HttpClients.createDefault();
        this.sessionId = sessionId;
    }


    public Connection getConnection() {
        return null;
    }

    @Override
    public void connect() throws IOException {
        Logger.info("Attempting to connect to Flink session...");
        openSession();
        Logger.info("Connected to Flink session. Session ID: " + sessionId);
    }
    public void openSession() throws IOException {
        if (this.sessionId != null) return;

        HttpPost openSession = new HttpPost(sqlGatewayUrl + "/v1/sessions");
        String payload = """
                {
                  "sessionName": "my_session",
                  "properties": {
                    "execution.result-mode": "table",
                    "execution.planner": "blink"
                  }
                }
            """;
        openSession.setEntity(new StringEntity(payload));
        openSession.setHeader("Content-Type", "application/json");

        try (CloseableHttpResponse response = httpClient.execute(openSession)) {
            JsonNode jsonResponse = objectMapper.readTree(response.getEntity().getContent());
            jsonResponse = jsonResponse.get("sessionHandle");
            if (jsonResponse != null && !jsonResponse.isNull()) {
                this.sessionId = jsonResponse.asText();
                System.out.println("Opened session: " + sessionId);
            } else {
                this.sessionId = null;
        }
        }
    }

    public void closeSession() throws IOException {
        if (sessionId != null) {
            HttpDelete delete = new HttpDelete(sqlGatewayUrl + "/v1/sessions/" + sessionId);
            try (CloseableHttpResponse response = httpClient.execute(delete)) {
                System.out.println("Closed session: " + sessionId);
            }
            sessionId = null;
        }
    }

    @Override
    public ResultSet execute(String sql) throws IOException {
        Logger.info("Executing SQL: " + sql);
        ResultSet rs = null;
        if (this.sessionId == null) {
            try {
                openSession();
            } catch (Exception e) {
                Logger.error("Failed to open session: " + e.getMessage());
                throw new IOException(e);
            }
        }

        //  Submit the SQL statement
        HttpPost submitQuery = new HttpPost(sqlGatewayUrl + "/v1/sessions/" + sessionId + "/statements");
        String queryPayload = "{\"statement\":\"" + sql.replace("\"", "\\\"") + "\"}";
        submitQuery.setEntity(new StringEntity(queryPayload));
        submitQuery.setHeader("Content-Type", "application/json");

        String operationHandle;
        try (CloseableHttpResponse queryResponse = httpClient.execute(submitQuery)) {
            JsonNode result = objectMapper.readTree(queryResponse.getEntity().getContent());
            JsonNode handleNode = result.get("operationHandle");

            if (handleNode == null || handleNode.isNull()) {
                Logger.error("No operation handle returned in response: " + result.toPrettyString());
                return rs;
            }

            operationHandle = handleNode.asText();
            Logger.info("Statement submitted. Operation handle: " + operationHandle);
        }

        //  Wait for statement to complete
        /*
        String status = "";
        String statusUrl = sqlGatewayUrl + "/v1/sessions/" + sessionId + "/statements/" + operationHandle;
        JsonNode statusResponse = null;

        while (!status.equals("FINISHED") && !status.equals("ERRORS") && !status.equals("CANCELED")) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Thread interrupted while waiting for query to complete", e);
            }

            HttpGet statusRequest = new HttpGet(statusUrl);
            if (statusRequest != null) {
                try (CloseableHttpResponse response = httpClient.execute(statusRequest)) {
                    statusResponse = objectMapper.readTree(response.getEntity().getContent());
                    System.out.println("Status response: " + statusResponse.toPrettyString());
                    status = statusResponse.get("status").asText();
                    Logger.info("Status of statement " + operationHandle + ": " + status);
                }
            }
        }

        if ("ERROR".equals(status)) {
            Logger.error("Statement failed: " + (statusResponse != null ? statusResponse.toPrettyString() : "unknown error"));
            throw new IOException("Query execution failed.");
        }*/

        //  Fetch results for SELECT/SHOW queries
        if (sql.trim().toUpperCase().startsWith("SELECT") || sql.trim().toUpperCase().startsWith("SHOW")) {
            String fetchUrl = sqlGatewayUrl + "/v1/sessions/" + sessionId + "/operations/" + operationHandle + "/result/0";
            String lastFetchUrl = null;
            int retries = 0;
            int maxRetries = 5;

            while (retries < maxRetries && fetchUrl != null) {
                Logger.info("Fetching result page " + (retries + 1) + " from " + fetchUrl);
                HttpGet fetchRequest = new HttpGet(fetchUrl);
                try (CloseableHttpResponse fetchResponse = httpClient.execute(fetchRequest)) {
                    JsonNode page = objectMapper.readTree(fetchResponse.getEntity().getContent());
                    Logger.info("Result page " + (retries + 1) + ": " + page.toPrettyString());

                    String resultType = page.path("resultType").asText();
                    if ("NOT_READY".equals(resultType)) {
                        Logger.info("Result not ready yet, will retry after delay...");
                        Thread.sleep(1000 + retries * 500);
                        continue;
                    }

                    Logger.info("Result page " + (retries + 1) + ": " + page.toPrettyString());

                    JsonNode nextResultUriNode = page.get("nextResultUri");
                    if (nextResultUriNode == null || nextResultUriNode.isNull()) {
                        Logger.info("No more result page.");
                        break;
                    }

                    String nextResultUri = nextResultUriNode.asText();
                    fetchUrl = nextResultUri.startsWith("/")
                            ? sqlGatewayUrl + nextResultUri
                            : nextResultUri;

                    if (fetchUrl.equals(lastFetchUrl)) {
                        break;
                    }

                    lastFetchUrl = fetchUrl;
                    retries++;
                    Thread.sleep(1000);
                } catch (Exception e) {
                    Logger.error("Failed to fetch result page: " + e.getMessage());
                    break;
                }
            }
        }
        return rs;
    }


    @Override
    public Object execute(String sql, Float timeout) throws Exception {
        return execute(sql);
    }
    @Override
    public List<String> getKeys(String table) {
        return List.of();
    }

    @Override
    public List<Pair<String, String>> getDatatypes(String table, List<String> variables) {
        return List.of();
    }

    @Override
    public void close() throws IOException {
        Logger.info("Closing Flink session...");

        closeSession();
        httpClient.close();

        Logger.info("Session closed successfully.");
    }
}
