package org.example;


import org.example.connection.Executor;
import org.example.decisionModule.DecisionModule;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.JoinType;
import org.example.sql.SqlQuerey;
import org.example.sql.Table;
import org.example.stat.Statistics;
import org.example.util.*;

import java.util.*;
import java.util.concurrent.CompletableFuture;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;



/*
| Format      | Human-Readable | Schema Registry Required | Schema Evolution | Notes                         |
| ----------- | -------------- | ------------------------ | ---------------- | ----------------------------- |
| `JSON`      | Yes          | No                     | No             | Simple, no schema enforcement |
| `AVRO`      | No           | Yes                    | Yes            | Common enterprise format      |
| `PROTOBUF`  | No           | Yes                    | Yes            | Compact, supports nesting     |
| `DELIMITED` | Yes (CSV)    | No                     | No             | For basic data ingestion      |
| `JSON_SR`   | Yes          | Yes                    | Yes            | Combines JSON + schema mgmt   |
 */
public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);
    static Executor executor = new Executor();
    static Statistics statistics = new Statistics(executor);
    static DecisionModule decisionModule = new DecisionModule(statistics);
    static DelegationEngine delegationEngine = new DelegationEngine(executor);

    public static void receiveQuery() {
        Scanner scanner = new Scanner(System.in);
        while (true) {
            System.out.print("SQL> ");
            String query = scanner.nextLine().trim();

            if (query.equalsIgnoreCase("exit") || query.equalsIgnoreCase("quit")) {
                System.out.println("Exiting...");
                break;
            }

            if (query.isEmpty()) {
                continue;
            }
            try {
                SqlQuerey sqlQuerey = new SqlQuerey(query);
                log.info("SQL query successfully parsed: " + sqlQuerey);
                try {
                    Object res = execute(sqlQuerey);
                    PrintOutput.printResult(res);
                } catch (Exception e) {
                    log.error(e.getMessage());
                }
            } catch (Exception e) {
                System.out.println(e.getMessage());
            }
        }
        scanner.close();
    }

    public static Object execute(SqlQuerey query) throws Exception {
            long start = System.currentTimeMillis();
            try {
                // Execute subqueries and decision logic
                CompletableFuture<List<Pair<Table, CompletableFuture<String>>>> queryFuture =
                        CompletableFuture.supplyAsync(() -> delegationEngine.executeSubqueries(query));

                CompletableFuture<Pair<Table, JoinType>> decisionFuture =
                        CompletableFuture.supplyAsync(() -> decisionModule.decide(query));

                CompletableFuture.allOf(queryFuture, decisionFuture).join();

                List<Pair<Table, CompletableFuture<String>>> subqueries = queryFuture.join();
                Pair<Table, JoinType> decision = decisionFuture.join();

                query.setJoinSide(decision.getFirst());
                query.setJoinType(decision.getSecond());

                log.info("Joining on side {} with join type {} {}", decision.getFirst().getSystem(), decision.getSecond(), query);

                CompletableFuture.allOf(
                        subqueries.stream().map(Pair::getSecond).toArray(CompletableFuture[]::new)
                ).join();

                subqueries.forEach(p -> {
                    String name = p.getSecond().join();
                    query.replaceTableName(p.getFirst(), name);
                });

                Object res = delegationEngine.execute(query);
                long duration = System.currentTimeMillis() - start;
                log.info("delegationEngine execution took {} ms", duration);
                return res;

            } catch (Exception e) {
                log.error("Delegation execution failed: {}", e.getMessage(), e);
                return null;
            }
    }


    public static void main(String[] args) {
      receiveQuery();
    }
}
