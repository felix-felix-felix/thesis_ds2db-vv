package org.example.stat.collectors;

import org.example.util.Pair;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ColumnStats implements Stat {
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
    public long getRowCount() {
        return rowCount;
    }
    public Double getAvg() {
        return avg;
    }
    public long getDistinctCount() {
        return distinctCount;
    }
    public String getMostCommonValue() {
        return mostCommonValue;
    }
    public double getNullFraction() {
        return nullFraction;
    }
    public Map<String, Integer> getValueDistribution() {
        return valueDistribution;
    }

    @Override
    public String toString() {
         String startValueDistribution = "{" + valueDistribution.keySet()
                .stream()
                .limit(15)
                .map(s-> new Pair(s, valueDistribution.get(s)).toString())
                 .collect(Collectors.joining(", ")) + "}";

        return String.format("RowCount: %d, Avg: %.2f, Distinct: %d, MostCommon: %s, NullFraction: %.2f, Dist: %s",
                rowCount,
                avg != null ? avg : 0.0,
                distinctCount,
                mostCommonValue,
                nullFraction,
                startValueDistribution);
    }

    @Override
    public Double getSize() {
        return 0.0;
    }


}
