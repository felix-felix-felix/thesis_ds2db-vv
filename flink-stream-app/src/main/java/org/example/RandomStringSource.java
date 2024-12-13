package org.example;

import org.apache.flink.streaming.api.functions.source.SourceFunction;

import java.util.Random;

public class RandomStringSource implements SourceFunction<String> {
    private volatile boolean isRunning = true;

    @Override
    public void run(SourceContext<String> ctx) {
        Random random = new Random();
        String[] words = {"apple", "banana", "cherry", "date", "elderberry"};
        while (isRunning) {
            ctx.collect(words[random.nextInt(words.length)]);
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void cancel() {
        isRunning = false;
    }
}

