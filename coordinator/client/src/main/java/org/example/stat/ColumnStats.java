package org.example.stat;

import java.util.Map;

public class ColumnStats {
    public long rowCount;
    public Double avg;
    public long distinctCount;
    public String mostCommonValue;
    public double nullFraction;
    public Map<String, Integer> valueDistribution;

    public ColumnStats(long rowCount, Double avg, long distinctCount, String mostCommonValue,
                       double nullFraction, Map<String, Integer> valueDistribution) {
        this.rowCount = rowCount;
        this.avg = avg;
        this.distinctCount = distinctCount;
        this.mostCommonValue = mostCommonValue;
        this.nullFraction = nullFraction;
        this.valueDistribution = valueDistribution;
    }

    @Override
    public String toString() {
        return String.format("RowCount: %d, Avg: %.2f, Distinct: %d, MostCommon: %s, NullFraction: %.2f, Dist: %s",
                rowCount, avg != null ? avg : 0.0, distinctCount, mostCommonValue, nullFraction, valueDistribution);
    }
}
