package org.example.connection.Executors;

import org.example.util.Pair;

import java.sql.Connection;
import java.sql.ResultSet;
import java.util.List;

public class DebugQueryExecutor implements QueryExecutor {
    public DebugQueryExecutor() {

    }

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
    public boolean tableExists(String table) {
        return false;
    }

    @Override
    public int tableCount(String table) {
        return 0;
    }

    @Override
    public void close() {}
}
