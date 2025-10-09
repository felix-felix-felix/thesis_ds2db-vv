package org.example.stat.collectors;

import java.util.Map;

public interface Stat {
    Double getAvg();
    String toString();
    Double getSize();

    Map<String, Integer> getValueDistribution();
}
