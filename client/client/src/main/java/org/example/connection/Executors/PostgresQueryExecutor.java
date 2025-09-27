package org.example.connection.Executors;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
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
    private HikariConfig hikariConfig = new HikariConfig();
    private static HikariDataSource dataSource;
    private boolean connected = false;




    public PostgresQueryExecutor() {
        if (dataSource == null) {
            synchronized (PostgresQueryExecutor.class) {
                if (dataSource == null) {
                    HikariConfig hikariConfig = new HikariConfig();
                    // Load values from Config
                    String host = config.getPostgres().getHost();
                    String port = config.getPostgres().getPort();
                    String database = config.getPostgres().getDb();
                    String user = config.getPostgres().getUser();
                    String password = config.getPostgres().getPassword();

                    String jdbcUrl = String.format("jdbc:postgresql://%s:%s/%s", host, port, database);
                    hikariConfig.setJdbcUrl(jdbcUrl);
                    hikariConfig.setUsername(user);
                    hikariConfig.setPassword(password);

                    // Optional tuning
                    hikariConfig.setMaximumPoolSize(10);
                    hikariConfig.setAutoCommit(true);

                    dataSource = new HikariDataSource(hikariConfig);
                    log.info("HikariCP connection pool initialized for {}", jdbcUrl);
                }
            }
        }
    }

    @Override
    public Connection getConnection() {
        try {
            return dataSource.getConnection();
        } catch (SQLException e) {
            log.error("Failed to get connection from pool", e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public void connect() {
        return;
    }

    @Override
    public ResultSet execute(String sql)  {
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

        try (Connection conn = getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, table);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString("attname"));
                }
            }

        } catch (SQLException e) {
            log.error(e.getMessage());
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

        try (Connection conn = getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, table);
            for (int i = 0; i < variables.size(); i++) {
                stmt.setString(i + 2, variables.get(i));
            }

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    datatypes.add(new Pair<>(rs.getString("column_name"), rs.getString("data_type")));
                }
            }

        } catch (SQLException e) {
            log.error("Failed to get primary keys for table: " + table, e);
        }

        return datatypes;
    }

    @Override
    public boolean tableExists(String table) {
        return false;
    }



    public ResultSet query(String sql, boolean print) throws SQLException {
        try (Connection conn = getConnection();
        Statement stmt = conn.createStatement(
                ResultSet.TYPE_SCROLL_INSENSITIVE,
                ResultSet.CONCUR_READ_ONLY
        )) {
            ResultSet rs = null;
            sql = sql.trim();
            if (sql.toUpperCase().startsWith("SELECT")) {
                for (int i = 0; i < 10; i++) {
                    rs = stmt.executeQuery(sql);
                    if (rs.next()) break;
                    try {
                        Thread.sleep(2000);
                    } catch (InterruptedException e) {
                        log.error(e.getMessage());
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
        } catch (SQLException e) {
            log.error(e.getMessage());
        }
        return null;
    }

    public int executeUpdate(String sql) throws SQLException {
        try (Connection connection = getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.executeUpdate(sql);
        }
        return 0;
    }

    public boolean executeGeneric(String sql) throws SQLException {
        try (Connection connection = getConnection();
             Statement stmt = connection.createStatement()) {
            return stmt.execute(sql);
        }
    }

    @Override
    public void close()  {
        if (dataSource != null) dataSource.close();
    }
}
