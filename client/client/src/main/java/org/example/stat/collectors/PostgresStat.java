package org.example.stat.collectors;

import org.example.connection.Executor;
import org.example.connection.Executors.PostgresQueryExecutor;
import org.example.connection.Executors.QueryExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class PostgresStat {
    private static final Logger log = LoggerFactory.getLogger(PostgresStat.class);
    public final String source = "psql";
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

        String sql = String.format("""
        SELECT a.attname, a.attnum
        FROM pg_attribute a
        JOIN pg_class c ON a.attrelid = c.oid
        JOIN pg_namespace n ON c.relnamespace = n.oid
        WHERE c.relname = '%s' AND n.nspname = '%s'
        ORDER BY a.attnum
    """, table, schema);


        try  {
            ResultSet rs = executor.execute(sql);
            while (rs.next()) {
                String columnName = rs.getString("attname");
                int attnum = rs.getInt("attnum");

                if (columnName.equalsIgnoreCase(col)) {
                    collectStats(table, Collections.singletonList(attnum));
                    return;
                }
            }
        } catch (Exception e){
        log.error("Failed to collect stats for {}.{}: {}", table, col, e.getMessage(), e);
        }
    }


    public void collectStats(String table, List<Integer> keyPositions) {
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
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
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

                        Map<String, Integer> freqMap = Arrays.stream(mostCommon)
                                .collect(Collectors.toMap(v -> v, v -> 1, Integer::sum));

                        ColumnStats colStats = new ColumnStats(
                                -1,
                                avgWidth,
                                (long) nDistinct,
                                mostCommon.length > 0 ? mostCommon[0] : null,
                                nullFrac,
                                freqMap
                        );

                        universalStat.putStat(source, dataset, column, colStats);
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

    private String[] parsePgArray(String pgArray) {
        if (pgArray == null) return new String[0];
        return pgArray.replaceAll("[{}]", "").split(",");
    }
    public void close() {

    }
}
