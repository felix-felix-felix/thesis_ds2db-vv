package org.example.conf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class StreamTopicTable {

    private static final StreamTopicTable INSTANCE = new StreamTopicTable();

    private final Map<String, String> topicsTable = new HashMap<>();
    private final Map<String, Map<Integer, String>> topicsTableColums = new HashMap<>();

    private StreamTopicTable() {}

    public static StreamTopicTable getInstance() {
        return INSTANCE;
    }


    public void addTable(String topic, String table) {
        topicsTable.put(table, topic );
        topicsTableColums.put(table, new HashMap<>());
    }
    public void addTable(String topic, String table, Integer pos, String col) {
        if (!topicsTable.containsKey(table)) {
            addTable(table, topic);
        }
        topicsTableColums.get(table).put(pos, col);
    }
    public String getTopic(String table) {
        return topicsTable.get(table);
    }
    public List<String> getTable(String topic) {
        List<String> tables = new ArrayList<>();
        for (Map.Entry<String, String> entry : topicsTable.entrySet()) {
            if (entry.getValue().equals(topic)) {
                tables.add(entry.getKey());
            }
        }
        return tables;
    }
    public Integer getColumn(String table, String col) {
        if (!topicsTableColums.containsKey(table)) {
            return null;
        }
        for (Map.Entry<Integer, String> entry : topicsTableColums.get(table).entrySet()) {
            if (entry.getValue().equals(col)) {
                return entry.getKey();
            }
        }
        return null;
    }
    public String getCol(String table, Integer pos) {
        if (!topicsTableColums.containsKey(table)) {
            return null;
        }
        for (Map.Entry<Integer, String> entry : topicsTableColums.get(table).entrySet()) {
            if (entry.getKey().equals(pos)) {
                return entry.getValue();
            }
        }
        return null;
    }
}
