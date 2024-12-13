package org.example;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

public class ToUpperCaseFunction implements FlatMapFunction<String, String> {
    @Override
    public void flatMap(String value, Collector<String> out) {
        out.collect(value.toUpperCase());
    }
}
