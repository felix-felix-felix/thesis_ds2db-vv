package org.example.stat.collectors;

import java.util.Map;

public interface Stat {
    Double getAvg();
    String toString();

    Map<String, Integer> getValueDistribution();
}
