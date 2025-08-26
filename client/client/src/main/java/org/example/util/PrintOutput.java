package org.example.util;

import io.confluent.ksql.api.client.BatchedQueryResult;
import io.confluent.ksql.api.client.Row;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

public class PrintOutput {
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
    public static String formatMap(Map<String, Integer> map) {
        return map.entrySet()
                .stream()
                .map(e -> String.format("%s -> %d", e.getKey(), e.getValue()))
                .collect(Collectors.joining("\n"));
    }

}
