package org.example.connection;

import org.example.util.Pair;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.SQLException;
import java.util.List;

public class HiveQueryExecutor implements QueryExecutor {

    private String jdbcUrl;
    private String user;
    private String password;
    private Connection connection;

    public HiveQueryExecutor(String jdbcUrl, String user, String password) {
        this.jdbcUrl = jdbcUrl;
        this.user = user;
        this.password = password;
    }

    @Override
    public void connect() throws SQLException {
        try {
            Class.forName("org.apache.hive.jdbc.HiveDriver");
            this.connection = DriverManager.getConnection(jdbcUrl, user, password);
        } catch (ClassNotFoundException e) {
            throw new SQLException("Hive JDBC Driver not found", e);
        }
    }

    @Override
    public ResultSet execute(String sql) throws SQLException {
        if (connection == null || connection.isClosed()) {
            throw new SQLException("No active Hive connection. Call connect() first.");
        }

        Statement statement = connection.createStatement();
        return statement.executeQuery(sql);  // ResultSet returned here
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

    public Connection getConnection() {
        return this.connection;
    }

    @Override
    public void close() throws SQLException {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }
}
