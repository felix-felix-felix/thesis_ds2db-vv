package org.example.stat;

import org.example.connection.QueryExecutor;

import javax.sql.DataSource;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

import static org.example.connection.QueryExecutor.*;

public class PostgresStat {
    private final QueryExecutor executor;

    public PostgresStat(QueryExecutor executor) {
        this.executor = executor;
    }
/*
    private List<Stat> fetchStats() throws SQLException {
        List<Stat> stats = new ArrayList<>();
        try (Connection conn = QueryExecutor.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT datname, numbackends, xact_commit, blks_read FROM pg_stat_database")) {

            while (rs.next()) {
                String dbName = rs.getString("datname");

                stats.add(new UniversalStat(dbName + ".connections", rs.getLong("numbackends"), "connections", "Active backend connections"));
                stats.add(new UniversalStat(dbName + ".commits", rs.getLong("xact_commit"), "tx", "Transaction commits"));
                stats.add(new UniversalStat(dbName + ".disk_reads", rs.getLong("blks_read"), "blocks", "Disk blocks read"));
            }
        }
        return stats;
    }*/
}

