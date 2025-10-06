package org.example.connection.Executors;

import org.example.sql.Sql;
import org.example.util.Pair;

import java.sql.Connection;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface QueryExecutor {


    Connection getConnection();

    void connect() throws Exception;
    Object execute(String sql) throws Exception;
    Object execute(String sql, Float timeout) throws Exception;
    List<String> getKeys(String table);
    List<Pair<String,String>> getDatatypes(String table, List<String> variables);
    boolean tableExists(String table);
    int tableCount(String table);
    void close() throws Exception;
}
