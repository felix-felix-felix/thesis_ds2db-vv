package org.example.util;

public class Pair<S, C> {
    private final S first;
    private final C second;

    public Pair(S first, C second) {
        this.first = first;
        this.second = second;
    }

    public S getFirst() {
        return first;
    }

    public C getSecond() {
        return second;
    }
    public String toString() {
        return "(" + first + ", " + second + ")";
    }
}
