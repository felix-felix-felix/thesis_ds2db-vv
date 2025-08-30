package org.example.queryGenerator;

import org.example.util.Pair;
import org.example.util.PrintOutput;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

public class RandomQuery {
    private Integer seed;
    private Random rnd;

    public RandomQuery(int seed) {
        this.seed = seed;
        rnd = new Random(seed);
    }

    public String genQuery() {
        List<String> selectPool = new ArrayList<>(List.of(
                "k.timestamp",
                "k.dist",
                "k.key",
                "k.data",
                "k.cond1",
                "k.cond2",
                "k.cond3",
                "k.cond4",
                "p.id",
                "p.date",
                "p.data",
                "p.cond1",
                "p.cond2",
                "p.cond3",
                "p.cond4"
        ));
        List<Pair<String, String>> wherePoolExclusiv = new ArrayList<>(List.of(
                new Pair<>("p.cond1 = 0", "k.cond1 = 1"),
                new Pair<>("p.cond2 = 0", "k.cond2 = 1"),
                new Pair<>("p.cond3 = 0", "k.cond3 = 1"),
                new Pair<>("p.cond4 = 0", "k.cond4 = 1"),
                new Pair<>("k.cond1 = 0", "k.cond1 = 1"),
                new Pair<>("k.cond2 = 0", "k.cond2 = 1"),
                new Pair<>("k.cond3 = 0", "k.cond3 = 1"),
                new Pair<>("k.cond4 = 0", "k.cond4 = 1")
        ));
        List<String> wherePool = new ArrayList<>(List.of(
                "k.cond1 = p.cond1",
                "k.cond1 = p.cond2",
                "k.cond1 = p.cond3",
                "k.cond1 = p.cond4",
                "k.cond2 = p.cond1",
                "k.cond2 = p.cond2",
                "k.cond2 = p.cond3",
                "k.cond2 = p.cond4",
                "k.cond3 = p.cond1",
                "k.cond3 = p.cond2",
                "k.cond3 = p.cond3",
                "k.cond3 = p.cond4",
                "k.cond4 = p.cond1",
                "k.cond4 = p.cond2",
                "k.cond4 = p.cond3",
                "k.cond4 = p.cond4"
        ));

        //duration = Duration.ofMinutes(20);
        Collections.shuffle(selectPool, rnd);
        List<String> selectedCols = selectPool.subList(0, 3 + rnd.nextInt(4));
        String select = String.join(", ", selectedCols);

        List<String> whereClauses = new ArrayList<>();

        Collections.shuffle(wherePool, rnd);
        int whereCount = 1 + rnd.nextInt(3);
        whereClauses.addAll(wherePool.subList(0, whereCount));

        if (rnd.nextBoolean()) {
            Pair<String, String> excl = wherePoolExclusiv.get(rnd.nextInt(wherePoolExclusiv.size()));
            whereClauses.add(excl.getFirst());
            whereClauses.add(excl.getSecond());
        }

        String where = whereClauses.isEmpty() ? "" : " AND " + String.join(" AND ", whereClauses);
        String limit = "LIMIT " + rnd.nextInt(500);
        String timeout = "TIMEOUT " + rnd.nextFloat(60.0f);
        int lim = rnd.nextInt(3);
        String restriction = limit + "\n" + timeout;
        if (lim == 0) {
           restriction = limit;
        } else if (lim == 1) {
            restriction = timeout;
        }
        String query = String.format("""
                SELECT %s
                FROM postgresql.pgdb.random_data AS p,
                     kafka.random_data_topic.random_stream AS k
                WHERE k.key = p.id %s
                %s""", select, where, restriction);
        seed = rnd.nextInt();
        return query;
    }
}
