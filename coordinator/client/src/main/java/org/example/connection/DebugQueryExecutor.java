package org.example.connection;

import java.sql.Connection;
import java.sql.ResultSet;

public class DebugQueryExecutor implements QueryExecutor {
    public DebugQueryExecutor() {

    }

    @Override
    public Connection getConnection() {
        return null;
    }

    @Override
    public void connect() {
    }

    @Override
    public ResultSet execute(String query) {
        System.out.println(query);
        return null;
    }
    @Override
    public void close() {}
}
