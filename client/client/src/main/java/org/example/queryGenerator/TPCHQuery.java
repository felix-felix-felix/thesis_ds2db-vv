package org.example.queryGenerator;

import org.example.sql.SqlQuerey;
import org.example.util.Pair;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.*;
import java.util.stream.Collectors;

public class TPCHQuery {
    private Integer seed;
    private Random rnd;

    public TPCHQuery(int seed) {
        this.seed = seed;
        this.rnd = new Random(seed);
    }

    public String genQuery() {
        List<String> postgresTables = List.of("customer", "lineitem");
        String postgresTable = postgresTables.get(rnd.nextInt(postgresTables.size()));

        Map<String, List<String>> tableColumns = Map.of(
                "customer", List.of("C_CUSTKEY", "C_NAME", "C_ADDRESS", "C_PHONE", "C_ACCTBAL", "C_MKTSEGMENT", "C_COMMENT"),
                "lineitem", List.of("L_ORDERKEY", "L_PARTKEY", "L_SUPPKEY", "L_LINENUMBER", "L_QUANTITY", "L_EXTENDEDPRICE", "L_DISCOUNT", "L_TAX", "L_COMMENT"),
                "orders",   List.of("O_ORDERKEY", "O_CUSTKEY", "O_ORDERSTATUS", "O_TOTALPRICE", "O_ORDERDATE", "O_ORDERPRIORITY", "O_CLERK", "O_SHIPPRIORITY", "O_COMMENT")
        );

        List<String> selectPool = new ArrayList<>();
        selectPool.addAll(tableColumns.get(postgresTable).stream().map(s-> "p." + s).collect(Collectors.toList()));
        selectPool.addAll(tableColumns.get("orders").stream().map(s-> "k." + s).collect(Collectors.toList()));

        Collections.shuffle(selectPool, rnd);
        List<String> selectedCols = selectPool.subList(0, Math.min(3 + rnd.nextInt(4), selectPool.size()));
        String select = String.join(", ", selectedCols);

        String joinCondition = "";
        if ("customer".equals(postgresTable)) {
            joinCondition = "k.O_CUSTKEY = p.C_CUSTKEY";
        } else {
            joinCondition = "k.O_ORDERKEY = p.L_ORDERKEY";
        }

        List<String> whereClauses = new ArrayList<>();
        int extraConditions = rnd.nextInt(3); // 0..2 extra
        for (int i = 0; i < extraConditions; i++) {
            String col = selectPool.get(rnd.nextInt(selectPool.size()));
            whereClauses.add(col + " IS NOT NULL");
        }

        String where = whereClauses.isEmpty() ? joinCondition : joinCondition + " AND " + String.join(" AND ", whereClauses);
        where = joinCondition;
        String limit = "LIMIT " + (1 + rnd.nextInt(500));
        String timeout = "TIMEOUT " + String.format("%.2f", rnd.nextDouble() * 60.0);
        int choice = rnd.nextInt(3);
        String restriction;
        if (choice == 0) {
            restriction = limit;
        } else if (choice == 1) {
            restriction = timeout;
        } else {
            restriction = limit + "\n" + timeout;
        }

        String query = String.format("""
            SELECT %s
            FROM postgresql.pgdb.%s AS p,
                 kafka.orders_topic.orders AS k
            WHERE %s
            %s
            """, select, postgresTable, where, restriction);

        seed = rnd.nextInt();
        return query;
    }
    public static void main(String[] args) {
        TPCHQuery tpchQuery = new TPCHQuery(42);
        for (int i = 0; i < 10; i++) {
            String q
            = tpchQuery.genQuery();
            SqlQuerey sql = new SqlQuerey(q);
            System.out.println(q);
            System.out.println(sql);
        }
    }
}
