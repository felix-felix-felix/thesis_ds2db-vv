package org.example.stat;

public class UniversalStat implements Stat {
    private final String name;
    private final long value;
    private final String unit;
    private final String description;

    public UniversalStat(String name, long value, String unit, String description) {
        this.name = name;
        this.value = value;
        this.unit = unit;
        this.description = description;
    }

    @Override public String getName() { return name; }
    @Override public long getValue() { return value; }
    @Override public String getUnit() { return unit; }
    @Override public String getDescription() { return description; }
}
