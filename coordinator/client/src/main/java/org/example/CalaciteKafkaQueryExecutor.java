package org.example.connection;

import java.sql.*;
import java.util.*;

public class CalaciteKafkaQueryExecutor {

    private final Connection connection;

    public CalaciteKafkaQueryExecutor(String modelPath) throws Exception {
        Properties info = new Properties();
        info.put("model", modelPath);
        this.connection = DriverManager.getConnection("jdbc:calcite:", info);
    }

    public List<Map<String, Object>> executeSelect(String sql) throws SQLException {
        List<Map<String, Object>> results = new ArrayList<>();

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {

            ResultSetMetaData meta = rs.getMetaData();
            int columnCount = meta.getColumnCount();

            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= columnCount; i++) {
                    row.put(meta.getColumnName(i), rs.getObject(i));
                }
                results.add(row);
            }
        }

        return results;
    }

    public void close() throws Exception {
        connection.close();
    }
}
