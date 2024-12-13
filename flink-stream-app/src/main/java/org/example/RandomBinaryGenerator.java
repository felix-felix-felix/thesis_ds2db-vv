package org.example;

import org.apache.flink.streaming.api.functions.source.SourceFunction;

import java.util.Random;

// Benutzerdefinierte Quelle für zufällige Binärzahlen
public class RandomBinaryGenerator implements SourceFunction<Integer> {
    private volatile boolean running = true;

    @Override
    public void run(SourceContext<Integer> ctx) {
        Random random = new Random();

        // Generiere kontinuierlich Werte bis zur Beendigung
        while (running) {
            ctx.collect(random.nextInt(2)); // 0 oder 1
            try {
                Thread.sleep(500); // Halbe Sekunde zwischen den Daten
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }
}