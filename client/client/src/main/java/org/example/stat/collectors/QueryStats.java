package org.example.stat.collectors;

import java.util.Map;

public class QueryStats implements Stat {
    private final long rows;
    private final int width;
    private final long sizeBytes;
    private final double executionTimeMs;

    public QueryStats(long rows, int width, long sizeBytes, double executionTimeMs) {
        this.rows = rows;
        this.width = width;
        this.sizeBytes = sizeBytes;
        this.executionTimeMs = executionTimeMs;
    }

    @Override
    public Double getAvg() {
        return 0.0;
    }

    public long getRows() {
        return rows;
    }
    public int getWidth() {
        return width;
    }
    public long getSizeBytes() {
        return sizeBytes;
    }
    public double getExecutionTimeMs() {
        return executionTimeMs;
    }
    @Override
    public String toString() {
        return "rows=" + rows +
                ", width=" + width +
                ", size=" + sizeBytes +
                " bytes, executionTime=" + executionTimeMs + " ms";
    }

    @Override
    public Map<String, Integer> getValueDistribution() {
        return Map.of();
    }
}
