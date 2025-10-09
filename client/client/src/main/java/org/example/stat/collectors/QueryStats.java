package org.example.stat.collectors;

import java.util.Map;

public class QueryStats implements Stat {
    private final long rows;
    private final int width;
    private final long sizeBytes;
    private final double executionTimeMs;


    public QueryStats(Long rows, Integer width, Long sizeBytes, Double executionTimeMs) {
        this.rows = rows != null ? rows : 0L;
        this.width = width != null ? width : 0;
        this.sizeBytes = sizeBytes != null ? sizeBytes : 0L;
        this.executionTimeMs = executionTimeMs != null ? executionTimeMs : 0.0;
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
    public Double getSize() {
        return (double) sizeBytes;
    }

    @Override
    public Map<String, Integer> getValueDistribution() {
        return Map.of();
    }
}
