package org.example.connection;

import org.example.util.Logger;
import org.example.util.Pair;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class PostgresQueryExecutor implements QueryExecutor {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(PostgresQueryExecutor.class);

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
        log.info("Executing query: {}", sql);
        return query(sql, false);
    }

    @Override
    public Object execute(String sql, Float timeout) throws Exception {
        return execute(sql);
    }

    @Override
    public List<String> getKeys(String table) {
        String sql = """
        SELECT a.attname
        FROM   pg_index i
        JOIN   pg_attribute a ON a.attrelid = i.indrelid
                             AND a.attnum = ANY(i.indkey)
        WHERE  i.indrelid = ?::regclass
        AND    i.indisprimary;
        """;

        List<String> keys = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, table);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString("attname"));
                }
            }
        } catch (SQLException e) {
            e.printStackTrace();
            throw new RuntimeException("Failed to get primary keys for table: " + table, e);
        }
        return keys;
    }

    @Override
    public List<Pair<String, String>> getDatatypes(String table, List<String> variables) {
        if (variables == null || variables.isEmpty()) return List.of();

        String placeholders = variables.stream()
                .map(v -> "?")
                .collect(Collectors.joining(", "));

        String sql = """
        SELECT column_name, data_type
        FROM information_schema.columns
        WHERE table_name = ?
        AND column_name IN (%s)
        """.formatted(placeholders);

        List<Pair<String, String>> datatypes = new ArrayList<>();
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, table);
            for (int i = 0; i < variables.size(); i++) {
                stmt.setString(i + 2, variables.get(i));
            }
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String column = rs.getString("column_name");
                    String type = rs.getString("data_type");
                    datatypes.add(new Pair<>(column, type));
                }
            }
        } catch (SQLException e) {
            e.printStackTrace();
            throw new RuntimeException("Failed to get datatypes for table: " + table, e);
        }

        return datatypes;
    }


    public ResultSet query(String sql, boolean print) throws SQLException {
        Statement stmt = connection.createStatement();
        ResultSet rs = null;
        sql = sql.trim();
        if (sql.toUpperCase().startsWith("SELECT")) {
            rs = stmt.executeQuery(sql);
            if (print) {
                ResultSetMetaData meta = rs.getMetaData();
                int columnCount = meta.getColumnCount();
                while (rs.next()) {
                    for (int i = 1; i <= columnCount; i++) {
                        System.out.print(meta.getColumnLabel(i) + ": " + rs.getString(i) + "\t");
                    }
                    System.out.println();
                }
            }
        } else {
            executeUpdate(sql);
        }
        return rs;
    }

    public int executeUpdate(String sql) throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.executeUpdate(sql);
        }
        return 0;
    }

    public boolean executeGeneric(String sql) throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            return stmt.execute(sql);
        }
    }

    @Override
    public void close() throws SQLException {
        if (connection != null) connection.close();
    }
}
