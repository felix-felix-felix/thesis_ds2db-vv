package org.example.util;

import io.confluent.ksql.api.client.BatchedQueryResult;
import io.confluent.ksql.api.client.Row;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class PrintOutput {
    public static void printResult(Object resultObj) {

        if (resultObj instanceof ResultSet result) {
            try {
                ResultSetMetaData metaData = result.getMetaData();
                int columnCount = metaData.getColumnCount();

                System.out.println("Result Columns:");
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = metaData.getColumnName(i);
                    String columnType = metaData.getColumnTypeName(i);
                    System.out.printf("  %s (%s)%n", columnName, columnType);
                }

                System.out.println("\nResult Data:");
                int rowCount = 0;
                while (result.next()) {
                    for (int i = 1; i <= columnCount; i++) {
                        String val = result.getString(i);
                        System.out.print(val != null ? val : "NULL");
                        if (i < columnCount) System.out.print(" | ");
                    }
                    System.out.println();
                    rowCount++;
                }

                System.out.println("\nTotal Rows: " + rowCount);

            } catch (Exception e) {
                System.err.println("Failed to read ResultSet: " + e.getMessage());
                e.printStackTrace();
            } finally {
                try {
                    result.close();
                } catch (Exception ignore) {
                }
            }

        } else if (resultObj instanceof BatchedQueryResult) {
            System.out.println("Result BatchedQueryResult:");
            BatchedQueryResult batchedQueryResult = (BatchedQueryResult) resultObj;
            try {
                List<Row> rows = batchedQueryResult.get();
                for (Row row : rows) {
                    System.out.println(row);
                }

            } catch (ExecutionException e) {
                throw new RuntimeException(e);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }

        } else if (resultObj instanceof List) {
            List<?> list = (List<?>) resultObj;

            if (!list.isEmpty() && list.get(0) instanceof Row) {
                System.out.println("Result List:\n");
                for (Row row : (List<Row>) list) {
                    List<String> values = row.values()
                            .stream()
                            .map(v -> v != null ? v.toString() : "NULL")
                            .toList();
                    System.out.println(String.join(" | ", values) + "\n");
                }
            } else {
                System.out.println("Generic List:\n");
                for (Object item : list) {
                    System.out.println(String.valueOf(item) + "\n");
                }
            }
        } else {
            System.out.println("Unknown result type: " + resultObj.getClass().getName());
            System.out.println(resultObj);
        }

    }
    public static String toStringResult(Object resultObj) {
        StringBuilder output = new StringBuilder();

        if (resultObj instanceof ResultSet result) {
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
                // optionally append stack trace or log it somewhere else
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
                output.append("Result List:\n");
                for (Row row : (List<Row>) list) {
                    List<String> values = row.values()
                            .stream()
                            .map(v -> v != null ? v.toString() : "NULL")
                            .toList();
                    output.append(String.join(" | ", values)).append("\n");
                }
            } else {
                output.append("Generic List:\n");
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

}
