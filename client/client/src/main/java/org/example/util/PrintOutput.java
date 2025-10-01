package org.example.util;

import io.confluent.ksql.api.client.BatchedQueryResult;
import io.confluent.ksql.api.client.Row;
import org.example.connection.Executors.PostgresQueryExecutor;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

public class PrintOutput {
    private static final org.slf4j.Logger log = LoggerFactory.getLogger(PrintOutput.class);
    public static void printResult(Object resultObj) {
        System.out.println(toStringResult(resultObj));

    }
    public static String toStringResult(Object resultObj) {
        StringBuilder output = new StringBuilder();

        if (resultObj instanceof ResultSet ) {
            ResultSet result = (ResultSet) resultObj;
            try {
                ResultSetMetaData metaData = result.getMetaData();
                int columnCount = metaData.getColumnCount();

                output.append("Result Columns:\n");
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = metaData.getColumnName(i);
                    String columnType = metaData.getColumnTypeName(i);
                    output.append(String.format("  %s (%s)%n", columnName, columnType));
                }

                output.append("\nResult Data:\n");
                int rowCount = 0;
                result.beforeFirst();
                while (result.next()) {
                    for (int i = 1; i <= columnCount; i++) {
                        String val = result.getString(i);
                        output.append(val != null ? val : "NULL");
                        if (i < columnCount) output.append(" | ");
                    }
                    output.append("\n");
                    rowCount++;
                }

                output.append("\nTotal Rows: ").append(rowCount).append("\n");

            } catch (Exception e) {
                output.append("Failed to read ResultSet: ").append(e.getMessage()).append("\n");
            } finally {
                try {
                    result.close();
                } catch (Exception ignore) {
                }
            }

        } else if (resultObj instanceof BatchedQueryResult) {
            output.append("Result BatchedQueryResult:\n");
            BatchedQueryResult batchedQueryResult = (BatchedQueryResult) resultObj;
            try {
                List<Row> rows = batchedQueryResult.get();

                if (!rows.isEmpty()) {
                    // Print header
                    Row firstRow = rows.get(0);

                    // Print rows
                    for (Row row : rows) {
                        output.append(row);
                        output.append("\n");
                    }
                } else {
                    output.append("(no rows)\n");
                }

            } catch (ExecutionException | InterruptedException e) {
                output.append("Failed to get BatchedQueryResult: ").append(e.getMessage()).append("\n");
            }

        } else if (resultObj instanceof List) {
            List<?> list = (List<?>) resultObj;
            if (!list.isEmpty() && list.get(0) instanceof Row) {
                output.append("Result List len " + list.size() + "\n");
                for (Row row : (List<Row>) list) {
                    List<String> values = row.values()
                            .stream()
                            .map(v -> v != null ? v.toString() : "NULL")
                            .toList();
                    output.append(String.join(" | ", values)).append("\n");
                }
            } else if (!list.isEmpty() && list.get(0) instanceof Map) {
                output.append("Result List<Map>, len = ").append(list.size()).append("\n");

                Map<?,?> firstRow = (Map<?,?>) list.get(0);
                List<String> headers = new ArrayList<>(firstRow.keySet().stream()
                        .map(Object::toString).toList());
                output.append(String.join(" | ", headers)).append("\n");

                for (Object item : list) {
                    Map<?,?> row = (Map<?,?>) item;
                    List<String> values = headers.stream()
                            .map(h -> {
                                Object val = row.get(h);
                                return val != null ? val.toString() : "NULL";
                            })
                            .toList();
                    output.append(String.join(" | ", values)).append("\n");
                }

            } else {
                output.append("Generic List len " + list.size() + "\n");
                for (Object item : list) {
                    output.append(String.valueOf(item)).append("\n");
                }
            }
    } else {
            output.append("Unknown result type: ").append(resultObj.getClass().getName()).append("\n");
            output.append(resultObj.toString()).append("\n");
        }

        return output.toString();
    }
    public static void logResultSize(String executor, Object resultObj) {
        int columns = 0;
        int rows = 0;
        long totalBytes = 0L;

        try {
            if (resultObj instanceof ResultSet) {
                ResultSet rs = (ResultSet) resultObj;
                ResultSetMetaData meta = rs.getMetaData();
                columns = meta.getColumnCount();

                rs.beforeFirst();
                while (rs.next()) {
                    rows++;
                    for (int i = 1; i <= columns; i++) {
                        String val = rs.getString(i);
                        if (val != null) totalBytes += val.getBytes(StandardCharsets.UTF_8).length;
                    }
                }
                rs.beforeFirst();

            } else if (resultObj instanceof BatchedQueryResult) {
                BatchedQueryResult batched = (BatchedQueryResult) resultObj;
                List<Row> rowList = batched.get();
                if (!rowList.isEmpty()) {
                    rows = rowList.size();
                    for (Row r : rowList) {
                        columns = 0;
                        for (Object v : r.values().getList()) {
                            columns += 1;
                            if (v != null) totalBytes += v.toString().getBytes(StandardCharsets.UTF_8).length;
                        }
                    }
                }

            } else if (resultObj instanceof List) {
                List<?> list = (List<?>) resultObj;

                if (!list.isEmpty() && list.get(0) instanceof Row) {
                    rows = list.size();
                    for (Row r : (List<Row>) list) {
                        columns = 0;
                        for (Object v : r.values().getList()) {
                            columns += 1;
                            if (v != null) totalBytes += v.toString().getBytes(StandardCharsets.UTF_8).length;
                        }
                    }

                } else if (!list.isEmpty() && list.get(0) instanceof Map) {
                    rows = list.size();
                    Map<?,?> first = (Map<?,?>) list.get(0);
                    columns = first.size();
                    for (Object obj : list) {
                        Map<?,?> row = (Map<?,?>) obj;
                        for (Object v : row.values()) {
                            if (v != null) totalBytes += v.toString().getBytes(StandardCharsets.UTF_8).length;
                        }
                    }

                } else {
                    rows = list.size();
                    columns = 1;
                    for (Object v : list) {
                        if (v != null) totalBytes += v.toString().getBytes(StandardCharsets.UTF_8).length;
                    }
                }

            } else {
                rows = 1;
                columns = 1;
                totalBytes = resultObj.toString().getBytes(StandardCharsets.UTF_8).length;
            }

        } catch (Exception e) {
            log.error("Failed to calculate result size: {}", e.getMessage(), e);
            return;
        }

        double sizeMB = totalBytes / (1024.0 * 1024.0);
        log.info("Result Size {}: cols={}, rows={}, size={} MB", executor, columns, rows, String.format("%.3f", sizeMB));
    }

    public static String formatMap(Map<String, Integer> map) {
        return map.entrySet()
                .stream()
                .map(e -> String.format("%s -> %d", e.getKey(), e.getValue()))
                .collect(Collectors.joining("\n"));
    }

}
