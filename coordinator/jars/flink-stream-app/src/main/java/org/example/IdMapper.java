package org.example;

import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;

public class IdMapper extends RichMapFunction<String, Tuple2<Long, String>> {
    private static final AtomicLong globalCounter = new AtomicLong(0);

    @Override
    public Tuple2<Long, String> map(String value) throws Exception {
        long id = globalCounter.getAndIncrement();
        return Tuple2.of(id, value);
    }
}
