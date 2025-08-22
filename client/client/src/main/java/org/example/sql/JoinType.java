package org.example.sql;

public enum JoinType {
    JOIN,       // Regular join
    SEMIJOIN;   // Semijoin

    @Override
    public String toString() {
        return name().toLowerCase();
    }
}

