package org.example.stat;

import org.example.connection.QueryExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

public class PostgresStat {
    private static final Logger log = LoggerFactory.getLogger(PostgresStat.class);
    public final String source = "psql";
    private final UniversalStat universalStat;
    private final QueryExecutor executor;

    public PostgresStat(UniversalStat universalStat, QueryExecutor executor) {
        this.universalStat = universalStat;
        this.executor = executor;
    }

    public void collectStats(String table) throws SQLException {
        collectStats(table, null);
    }

    public void collectStats(String table, List<Integer> keyPositions) throws SQLException {
        String schema = "public";
        String dataset = table;

        try (Connection conn = executor.getConnection();
             Statement stmt = conn.createStatement()) {

            // if not that recent do : stmt.execute("ANALYZE " + table);

            String sql = "SELECT attname, avg_width, null_frac, n_distinct, most_common_vals " +
                    "FROM pg_stats WHERE tablename = ? AND schemaname = ?";
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, table);
                ps.setString(2, schema);

                try (ResultSet rs = ps.executeQuery()) {
                    int colIndex = 0;

                    while (rs.next()) {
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
            }
        }
    }

    private String[] parsePgArray(String pgArray) {
        if (pgArray == null) return new String[0];
        return pgArray.replaceAll("[{}]", "").split(",");
    }
}
