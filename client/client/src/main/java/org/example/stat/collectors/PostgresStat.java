package org.example.stat.collectors;

import org.example.connection.Executor;
import org.example.connection.Executors.PostgresQueryExecutor;
import org.example.connection.Executors.QueryExecutor;
import org.example.sql.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class PostgresStat {
    private static final Logger log = LoggerFactory.getLogger(PostgresStat.class);
    public final String source = "postgresql";
    private final UniversalStat universalStat;
    private final PostgresQueryExecutor executor;
    private final Map<String, Long> lastChecked = new HashMap<>();
    private final long checkInterval = TimeUnit.HOURS.toMillis(1);

    public PostgresStat(UniversalStat universalStat, Executor executor) {
        this.universalStat = universalStat;
        this.executor = executor.getPostgresQueryExecutor();
        this.executor.connect();
    }

    public void collectStats(String table) {
        collectStats(table, (List<Integer>) null);
    }

    public void collectStats(String table, String col) {
        String schema = "public";
        log.info("Collecting stats for {}.{}", table, col);

        String sql = """
        SELECT a.attname, a.attnum
        FROM pg_attribute a
        JOIN pg_class c ON a.attrelid = c.oid
        JOIN pg_namespace n ON c.relnamespace = n.oid
        WHERE c.relname = ? AND n.nspname = ?
        ORDER BY a.attnum
        """;

        try (Connection conn = executor.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            ps.setString(1, table);
            ps.setString(2, schema);

            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String columnName = rs.getString("attname");
                    int attnum = rs.getInt("attnum");

                    if (columnName.equalsIgnoreCase(col)) {
                        collectStats(table, Collections.singletonList(attnum - 1));
                        return;
                    }
                }
            }
        } catch (SQLException e) {
            log.error("Failed to collect stats for {}.{}: {}", table, col, e.getMessage(), e);
        }
    }



    public void collectStats(String table, List<Integer> keyPositions) {
        collectStats(table, keyPositions, null);
    }
    public void collectStats(String table, List<Integer> keyPositions, String colname) {
        log.info("Collecting stats for {}.{}", table, keyPositions);
        String schema = "public";
        String dataset = table;

        try (Connection conn = executor.getConnection();
             Statement stmt = conn.createStatement()) {

            log.debug("sql: {}", stmt);
            // if not that recent do : stmt.execute("ANALYZE " + table);
            for (String t : lastChecked.keySet()) {
                //log.debug(t + lastChecked.get(t) + (System.currentTimeMillis() - lastChecked.get(t)));
            }
            if (!lastChecked.containsKey(table)) {
                lastChecked.put(table, System.currentTimeMillis());
                log.info("Analyzing stats for {}.{}", table, keyPositions);
                stmt.execute("ANALYZE " + table);
            }
            if (System.currentTimeMillis() - lastChecked.get(table) > checkInterval) {
                log.info("Analyzing stats for {}.{} last checked {}", table, keyPositions, lastChecked.get(table));
                stmt.execute("ANALYZE " + table);
                lastChecked.put(table, System.currentTimeMillis());
            }

            String sql = "SELECT attname, avg_width, null_frac, n_distinct, most_common_vals " +
                    "FROM pg_stats WHERE tablename = ? AND schemaname = ?";
            try (Connection conn2 = executor.getConnection();
                    PreparedStatement ps = conn2.prepareStatement(sql)) {
                ps.setString(1, table);
                ps.setString(2, schema);
                //log.debug("sql: {}", ps);

                try (ResultSet rs = ps.executeQuery()) {
                    //log.debug("result: {}", rs);
                    int colIndex = 0;

                    while (rs.next()) {
                        //log.debug("colIndex: {}", colIndex);
                        if (keyPositions != null && !keyPositions.contains(colIndex)) {
                            colIndex++;
                            continue;
                        }

                        String column = rs.getString("attname");
                        double avgWidth = rs.getDouble("avg_width");
                        double nullFrac = rs.getDouble("null_frac");
                        double nDistinct = rs.getDouble("n_distinct");
                        String[] mostCommon = parsePgArray(rs.getString("most_common_vals"));


                        String sql2 = String.format("""
        SELECT %s, count(*) as count
        FROM %s.%s
        GROUP BY %s
        """, column, schema, table, column);

                        Map<String, Integer> freqMap = new HashMap<>();
                        try (Connection conn3 = executor.getConnection();
                             Statement freqStmt = conn3.createStatement();
                             ResultSet rs2 = freqStmt.executeQuery(sql2)) {
                            while (rs2.next()) {
                                String val = rs2.getString(1);
                                int count = rs2.getInt(2);
                                freqMap.put(val, count);
                            }
                        }

                        ColumnStats colStats = new ColumnStats(
                                -1,
                                avgWidth,
                                (long) nDistinct,
                                mostCommon.length > 0 ? mostCommon[0] : null,
                                nullFrac,
                                freqMap
                        );
                        if (colname == null) {
                            universalStat.putStat(source, dataset, column, colStats);
                        } else {
                            universalStat.putStat(source, dataset, colname, colStats);
                        }
                        colIndex++;
                    }
                }
            } catch (SQLException e) {
                log.error(e.getMessage());
            }
        } catch (SQLException e) {
            log.error(e.getMessage());
        }
    }


    private long regexToLong(String text, String regex) {
        Matcher m = Pattern.compile(regex).matcher(text);
        if (m.find()) {
            return Long.parseLong(m.group(1));
        }
        return 0;
    }

    public void collectStats(Subquery sql) {
        Long rows = null;
        Integer width = null;
        Long sizeBytes = null;
        Double executionTimeMs = null;

        try (Connection conn = executor.getConnection();
             Statement stmt = conn.createStatement()) {
            String query ="EXPLAIN (ANALYZE, BUFFERS) " + sql.toString();
            log.info("sql: {}", query);
            stmt.executeQuery(query);

            try (ResultSet rs = stmt.getResultSet()) {
                while (rs.next()) {

                    String line = rs.getString(1);
                    //System.out.println(line);

                    // Parse rows and width
                    if (line.contains("rows=") && line.contains("width=")) {

                        rows =regexToLong(line, "rows=([0-9]+)");
                        width = (int) regexToLong(line, "width=([0-9]+)");
                        sizeBytes = rows * width;
                    }

                    // Parse execution time
                    if (line.startsWith("Execution Time:")) {
                        executionTimeMs = Double.parseDouble(line.replaceAll("[^0-9.]", ""));
                    }
                }
            }

        } catch (SQLException e) {
            log.error(e.getMessage());
        }
        if (rows == null || width == null || sizeBytes == null || executionTimeMs == null) {
            log.warn("No rows or width or size bytes found {} rows:{} width:{} sizeBytes:{} executionTimeMs:{}", sql.toString(), rows, width, sizeBytes, executionTimeMs);
        }
        QueryStats qs = new QueryStats(rows, width, sizeBytes, executionTimeMs);
        universalStat.putStat(sql.getSource().getSystem(), sql.getSource().getName(), sql, qs);
    }

    private String[] parsePgArray(String pgArray) {
        if (pgArray == null) return new String[0];
        return pgArray.replaceAll("[{}]", "").split(",");
    }
    public void close() {

    }

    public static void main(String[] args) {
        Table table = new Table("postgresql","pgdb","lineitem", "l");
        Variable var1 = new Variable("l.L_ORDERKEY", null, "INTEGER");
        Variable var2 = new Variable("l.L_LINENUMBER", null, "INTEGER");
        Variable var3 = new Variable("l.L_SHIPMODE", null, "CHAR(10)");
        Condition con1 = new Condition(var2, new Variable("300", true), ">");
        Condition con2 = new Condition(var3, new Variable("'F'", true), "=");
        Conditions cons = new Conditions();
        cons.add(con1);
        cons.add(con2, "AND");
        Subquery sql = new Subquery(table, List.of(var1, var2, var3), cons);
        System.out.println(sql.toString());
        UniversalStat us = new UniversalStat();
        Executor executor = new Executor();
        PostgresStat ps = new PostgresStat(us, executor);
        ps.collectStats(sql);

    }

}
