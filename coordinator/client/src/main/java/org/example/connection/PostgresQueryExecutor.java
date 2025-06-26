package org.example.connection;

import org.example.util.Logger;

import java.sql.*;

public class PostgresQueryExecutor implements QueryExecutor {

    private final String url;
    private final String user;
    private final String password;

    private Connection connection;

    public PostgresQueryExecutor() {
        String host = System.getenv().getOrDefault("POSTGRES_HOST", "localhost");
        String port = System.getenv().getOrDefault("POSTGRES_PORT", "5432");
        String db = System.getenv().getOrDefault("POSTGRES_DB", "pgdb");
        this.user = System.getenv().getOrDefault("POSTGRES_USER", "postgres");
        this.password = System.getenv().getOrDefault("POSTGRES_PASSWORD", "postgres");

        this.url = String.format("jdbc:postgresql://%s:%s/%s", host, port, db);
    }

    @Override
    public Connection getConnection() {
        if (connection == null) {
            try {
                connect();
            } catch (SQLException e) {
                Logger.error(e.getMessage());
                e.printStackTrace();
            }
        }
        return connection;
    }

    @Override
    public void connect() throws SQLException {
        this.connection = DriverManager.getConnection(url, user, password);
        System.out.println("Connected to PostgreSQL at " + url);
    }

    @Override
    public ResultSet execute(String sql) throws SQLException {
        return query(sql, false);
    }
    public ResultSet query(String sql, boolean print) throws SQLException {
        ResultSet rs;
        try (Statement stmt = connection.createStatement()) {
            rs = stmt.executeQuery(sql);
            ResultSetMetaData meta = rs.getMetaData();
            int columnCount = meta.getColumnCount();
                while (rs.next() && print) {
                    for (int i = 1; i <= columnCount; i++) {
                        System.out.print(meta.getColumnLabel(i) + ": " + rs.getString(i) + "\t");
                    }
                    System.out.println();
            }
        }
        return rs;
    }

    @Override
    public void close() throws SQLException {
        if (connection != null) connection.close();
    }
}
