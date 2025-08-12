package org.example.connection;

import org.example.util.Pair;

import java.sql.Connection;
import java.sql.ResultSet;
import java.util.List;

public interface QueryExecutor {


    Connection getConnection();

    void connect() throws Exception;
    Object execute(String sql) throws Exception;
    Object execute(String sql, Float timeout) throws Exception;
    List<String> getKeys(String table);
    List<Pair<String,String>> getDatatypes(String table, List<String> variables);

    void close() throws Exception;
}
