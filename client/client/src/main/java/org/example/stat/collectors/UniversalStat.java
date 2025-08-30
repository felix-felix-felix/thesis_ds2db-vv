package org.example.stat.collectors;

import org.example.util.Pair;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class UniversalStat implements Stat {

    private final Map<String, ColumnStats> statsByKey = new HashMap<>();


    public void putStat(String source, String dataset, Integer position, ColumnStats stats) {
        String key = source + "." + dataset + ".kry[" + position + "]";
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

    public ColumnStats getStat(String source, String dataset, Integer position){
        String key = source + "." + dataset + ".key[" + position + "]";
        key = key.toLowerCase();
        return statsByKey.get(key);
    }
    public ColumnStats getStat(String source, String dataset, String column) {
        String key = source + "." + dataset + "." + column;
        key = key.toLowerCase();
        return getStat(key);
    }
    public ColumnStats getStat(String key) {
        key = key.toLowerCase();
        return statsByKey.get(key);
    }
    public List<Pair<String,ColumnStats>> getSourceStat(String source) {
        String prefix = source + ".";
        prefix = prefix.toLowerCase();
        String finalPrefix = prefix;
        return statsByKey.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(finalPrefix))
                .map(e-> new Pair<>(e.getKey(), e.getValue()))
                .toList();
    }
    public List<Pair<String,ColumnStats>> getDatasetStat(String source, String dataset) {
        String prefix = source + "." + dataset + ".";
        prefix = prefix.toLowerCase();
        String finalPrefix = prefix;
        return statsByKey.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(finalPrefix))
                .map(e-> new Pair<>(e.getKey(), e.getValue()))
                .toList();
    }

    public Map<String, ColumnStats> getAllStats() {
        return statsByKey;
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder("UniversalStat:\n");
        for (Map.Entry<String, ColumnStats> entry : statsByKey.entrySet()) {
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


    @Override public String getName() { return null; }
    @Override public long getValue() { return 0; }
    @Override public String getUnit() { return null; }
    @Override public String getDescription() { return null; }
}
