package org.example.stat.collectors;

import org.example.sql.SqlQuerey;
import org.example.sql.Subquery;
import org.example.util.Pair;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class UniversalStat {

    private final Map<String, Stat> statsByKey = new HashMap<>();

    public void putStat(String source, String dataset, Subquery sql, QueryStats qs) {
      String key = source + "." + dataset + "." + sql.toString();
      putStat(key, qs);
    }
    public void putStat(String key, QueryStats qs) {
        statsByKey.put(key.replace(" ","_").toLowerCase(), qs);
    }

    public void putStat(String source, String dataset, Integer position, ColumnStats stats) {
        String key = source + "." + dataset + ".key[" + position + "]";
        key = key.toLowerCase();
        putStat(key, stats);
    }
    public void putStat(String source, String dataset, String column, ColumnStats stats) {
        String key = source + "." + dataset + "." + column;
        key = key.toLowerCase();
        putStat(key, stats);
    }

    public void putStat(String key, ColumnStats stats) {
        key = key.toLowerCase();
        statsByKey.put(key, stats);
    }
    public Stat getStat (Subquery sql) {
        return getStat(sql.getSource().getSystem(), sql.getSource().getName(), sql);
    }
    public Stat getStat(String source, String dataset, Subquery sql) {
        String key = source + "." + dataset + "." + sql.toString();
        return getStat(key);
    }

    public Stat getStat(String source, String dataset, Integer position){
        String key = source + "." + dataset + ".key[" + position + "]";
        key = key.toLowerCase();
        return statsByKey.get(key);
    }
    public Stat getStat(String source, String dataset, String column) {
        String key = source + "." + dataset + "." + column;
        key = key.toLowerCase();
        return getStat(key);
    }
    public Stat getStat(String key) {
        key = key.replace(" ", "_").toLowerCase();
        return statsByKey.get(key);
    }
    public List<Pair<String, Stat>> getSourceStat(String source) {
        String prefix = source + ".";
        prefix = prefix.toLowerCase();
        String finalPrefix = prefix;
        return statsByKey.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(finalPrefix))
                .map(e-> new Pair<>(e.getKey(), e.getValue()))
                .toList();
    }
    public List<Pair<String, Stat>> getDatasetStat(String source, String dataset) {
        String prefix = source + "." + dataset + ".";
        prefix = prefix.toLowerCase();
        String finalPrefix = prefix;
        return statsByKey.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(finalPrefix))
                .map(e-> new Pair<>(e.getKey(), e.getValue()))
                .toList();
    }

    public Map<String, Stat> getAllStats() {
        return statsByKey;
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder("UniversalStat:\n");
        for (Map.Entry<String, Stat> entry : statsByKey.entrySet()) {
            builder.append("  ").append(entry.getKey()).append(" : ").append(entry.getValue()).append("\n");
        }
        return builder.toString();
    }
    public boolean statExists(String source, String dataset, String column) {
        String key = source + "." + dataset + "." + column;
        key = key.toLowerCase();
        return statsByKey.containsKey(key);
    }
    public boolean statExists(String source, String dataset, Integer pos) {
        String key = source + "." + dataset + ".key[" + pos + "]";
        key = key.toLowerCase();
        return statsByKey.containsKey(key);
    }
    public boolean statExists(String source, String dataset, Subquery sql) {
        String key = source + "." + dataset + "." + sql.toString();
        key = key.replace(" ", "_").toLowerCase();
        return statsByKey.containsKey(key);
    }
}
