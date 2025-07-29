package org.example.connection;

import java.sql.Connection;
import java.sql.ResultSet;
import java.util.List;

public interface QueryExecutor {


    Connection getConnection();

    void connect() throws Exception;
    Object execute(String sql) throws Exception;
    List<String> getKeys(String table);
    List<String> getDatatypes(String table, List<String> variables);

    void close() throws Exception;
}
