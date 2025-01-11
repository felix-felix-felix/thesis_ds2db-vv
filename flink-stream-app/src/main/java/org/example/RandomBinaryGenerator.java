package org.example;

import org.apache.flink.streaming.api.functions.source.SourceFunction;
import java.io.Serializable;

public class RandomBinaryGenerator implements SourceFunction<Integer>, Serializable {
    private static final long serialVersionUID = 1L;
    private volatile boolean isRunning = true;
    @Override
    public void run(SourceContext<Integer> ctx) throws Exception {
        while (isRunning) {
            try {
                synchronized (ctx.getCheckpointLock()) {
                    ctx.collect((int) (Math.random() * 2));
                }
                Thread.sleep(1000);
            } catch (Exception e) {
                if (isRunning) {
                    throw e;
                }
            }
        }
    }


    @Override
    public void cancel() {
        isRunning = false;
    }
}
