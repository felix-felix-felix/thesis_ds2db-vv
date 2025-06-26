package org.example.connection;

import java.sql.Connection;
import java.sql.ResultSet;

public interface QueryExecutor {

    Connection getConnection();

    void connect() throws Exception;
    ResultSet execute(String sql) throws Exception;
    void close() throws Exception;
}
