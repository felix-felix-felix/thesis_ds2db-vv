package org.example.stat.collectors;

public interface Stat {
    String getName();
    long getValue();
    String getUnit();
    String getDescription();
}
