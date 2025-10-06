package org.example.connection.Executors;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.example.conf.Config;
import org.example.sql.Sql;
import org.example.util.HashUtil;
import org.example.util.Pair;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

public class PostgresQueryExecutor implements QueryExecutor {

    private static final org.slf4j.Logger log = LoggerFactory.getLogger(PostgresQueryExecutor.class);
    private final Config config = new Config();
    private HikariConfig hikariConfig = new HikariConfig();
    private static HikariDataSource dataSource;
    private boolean connected = false;


    private final Object updateLock = new Object();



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
    public List<Map<String, Object>> execute(String sql)  {
        synchronized (updateLock) {
            log.info("Executing query: {}", sql);
            try {
                return query(sql, false);
            } catch (SQLException e) {
                log.error(e.getMessage());
            }
            return null;
        }
    }

    @Override
    public List<Map<String, Object>> execute(String sql, Float timeout)  {
        return execute(sql);
    }

    @Override
    public List<String> getKeys(String table) {
        String sql = """
   SELECT c.column_name, c.data_type
   FROM information_schema.table_constraints tc
   JOIN information_schema.constraint_column_usage AS ccu USING (constraint_schema, constraint_name)
   JOIN information_schema.columns AS c ON c.table_schema = tc.constraint_schema
     AND tc.table_name = c.table_name AND ccu.column_name = c.column_name
   WHERE constraint_type = 'PRIMARY KEY' and tc.table_name = ?;
        """;

        List<String> keys = new ArrayList<>();

        try (Connection conn = getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, table);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    keys.add(rs.getString("column_name"));
                }
            }

        } catch (SQLException e) {
            log.error(e.getMessage());
        }

        return keys;
    }

    @Override
    public int tableCount(String table) {
        synchronized (updateLock) {
            String sql = "SELECT COUNT(*) FROM " + table;

            try (Connection conn = getConnection();
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(sql)) {
                if (rs.next()) {
                    return rs.getInt(1);
                }
            } catch (SQLException e) {
                throw new RuntimeException(e);
            }
            return -1;
        }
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
        AND column_name ILIKE ANY (ARRAY[%s])
        """.formatted(placeholders);

        Map<String, Pair<String, String>> datatypes = new HashMap<>();

        try (Connection conn = getConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {

            stmt.setString(1, table);

            for (int i = 0; i < variables.size(); i++) {
                stmt.setString(i + 2, variables.get(i).toUpperCase());
            }

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {

                    String colName = rs.getString("column_name");
                    String dataType = rs.getString("data_type");
                    log.debug("colName: {}, dataType: {}", colName, dataType);
                    datatypes.put(colName.toLowerCase(), new Pair<>(colName, dataType));
                }
            } catch (SQLException e) {
                log.error(e.getMessage());
            }

        } catch (SQLException e) {
            log.error("Failed to get primary keys for table: " + table, e);
        }

        List<Pair<String, String>> orderedResult = new ArrayList<>();
        for (String var : variables) {
            Pair<String, String> pair = datatypes.get(var.toLowerCase());
            if (pair != null) {
                orderedResult.add(pair);
            }
        }
        return orderedResult;
    }

    @Override
    public boolean tableExists(String table) {
        return false;
    }


    public List<Map<String, Object>> query(String sql, boolean print) throws SQLException {
        List<Map<String, Object>> results = new ArrayList<>();

        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement(
                     ResultSet.TYPE_SCROLL_INSENSITIVE,
                     ResultSet.CONCUR_READ_ONLY
             )) {
            sql = sql.trim();

            if (sql.toUpperCase().startsWith("SELECT")) {
                for (int i = 0; i < 10; i++) {
                    try (ResultSet rs = stmt.executeQuery(sql)) {
                        if (rs.next()) {
                            ResultSetMetaData meta = rs.getMetaData();
                            int columnCount = meta.getColumnCount();

                            do {
                                Map<String, Object> row = new LinkedHashMap<>();
                                for (int j = 1; j <= columnCount; j++) {
                                    row.put(meta.getColumnLabel(j), rs.getObject(j));
                                }
                                results.add(row);
                            } while (rs.next());

                            break;
                        }
                    }

                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        log.error("Interrupted while retrying query", e);
                        Thread.currentThread().interrupt();
                    }
                }

                if (print) {
                    for (Map<String, Object> row : results) {
                        row.forEach((k, v) -> System.out.print(k + ": " + v + "\t"));
                        System.out.println();
                    }
                }

            } else {
                executeUpdate(sql);
            }

        } catch (SQLException e) {
            log.error("SQL Error: {}", e.getMessage(), e);
            throw e;
        }

        return results;
    }


    public int executeUpdate(String sql) throws SQLException {
        synchronized (updateLock) {
            try (Connection connection = getConnection();
             Statement stmt = connection.createStatement()) {
            connection.setAutoCommit(true);
            log.debug("executing update: {}", sql);
            stmt.executeUpdate(sql);
            log.debug("updated rows: {}", stmt.getUpdateCount());
        }
        return 0;}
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
