package org.example.connection.Executors;

import org.example.conf.Config;
import org.example.sql.Sql;
import org.example.util.HashUtil;
import org.example.util.Pair;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class PostgresQueryExecutor implements QueryExecutor {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(PostgresQueryExecutor.class);
    private final Config config = new Config();
    private final String host;
    private final String port;
    private final String database;
    private final String url;
    private final String user;
    private final String password;
    private boolean connected = false;


    private Connection connection;

    public PostgresQueryExecutor() {
        this.host = config.getPostgres().getHost();
        this.port = config.getPostgres().getPort();
        this.database = config.getPostgres().getDb();
        this.url = String.format("jdbc:postgresql://%s:%s/%s", host, port, database);
        this.user = config.getPostgres().getUser();
        this.password = config.getPostgres().getPassword();
    }
    @Override
    public Connection getConnection() {
        if (connection == null) {
                connect();

        }
        return connection;
    }

    @Override
    public void connect() {
        if (connected) {
            return;
        }
        try {
            this.connection = DriverManager.getConnection(url, user, password);
        } catch (SQLException e) {
           log.error(e.getMessage());
        }
        log.info("Connected to PostgreSQL at " + url);
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("SET TIMEZONE TO 'Europe/Berlin'");
            log.info("Set timezone to Europe/Berlin");
            connection.setAutoCommit(true);
        }catch (SQLException e) {
            log.error(e.getMessage());
        }
    }

    @Override
    public ResultSet execute(String sql)  {
        if (!connected) {
            connect();
        }
        log.info("Executing query: {}", sql);
        try {
            return query(sql, false);
        } catch (SQLException e) {
            log.error(e.getMessage());
        }
        return null;
    }

    @Override
    public ResultSet execute(String sql, Float timeout)  {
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
        if (!connected) {
            connect();
        }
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

    @Override
    public boolean tableExists(String table) {
        return false;
    }


    public ResultSet query(String sql, boolean print) throws SQLException {
        Statement stmt = connection.createStatement(
                ResultSet.TYPE_SCROLL_INSENSITIVE,
                ResultSet.CONCUR_READ_ONLY
        );
        ResultSet rs = null;
        sql = sql.trim();
        if (sql.toUpperCase().startsWith("SELECT")) {
            for (int i = 0 ; i <10; i++){
                rs = stmt.executeQuery(sql);
                if (rs.next()) break;
                try {
                    Thread.sleep(2000);
                }catch (InterruptedException e){
                    e.printStackTrace();
                }

            }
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
    public void close()  {
        try {
            if (connection != null) connection.close();
        } catch (SQLException e) {
            log.error("Failed to close PostgreSQL connection", e);
        }
    }
}
