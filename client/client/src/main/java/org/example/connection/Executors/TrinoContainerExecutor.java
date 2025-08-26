package org.example.connection.Executors;
import org.example.delegationEngine.DelegationEngine;
import org.example.sql.JoinType;
import org.example.sql.SqlQuerey;
import org.example.sql.Table;
import org.example.util.PrintOutput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

public class TrinoContainerExecutor {


    private static final Logger log = LoggerFactory.getLogger(TrinoContainerExecutor.class);



    private static List<String> runCommand(String query) {
        List<String> command = new ArrayList<>();
        command.add("docker");
        command.add("exec");
        command.add("-i");
        command.add("trino");
        command.add("trino");
        command.add("--execute");
        command.add(query);

        System.out.println(command);
        ProcessBuilder pb = new ProcessBuilder(command);
        pb.redirectErrorStream(true);
        List<String> output = new ArrayList<>();
        try {
            Process process = pb.start();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream()))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    List<String> l = Arrays.asList(line.split("\",\""));
                    l = l.stream()
                            .map(s -> s.replaceAll("^\"|\"$", ""))
                            .collect(Collectors.toList());
                    output.add(String.join(" | ", l));
                }
            }
            int exitCode = process.waitFor();
            log.info("Exit code: " + exitCode);
            assert exitCode == 0;
        }catch (AssertionError e) {
          log.error(e.getMessage() + " " + PrintOutput.toStringResult(output));
        } catch (Exception e) {
            log.error(e.getMessage() + command);
        }
        return output;
    }

    public static List<String> execute(String query) {
        return execute(new SqlQuerey(query));
    }

    public static List<String> execute (SqlQuerey query) {

        Table kafka = query.getFrom().stream().filter(t -> t.getSystem().equals("kafka")).findFirst().get();
        Table postgres = query.getFrom().stream().filter(t -> t.getSystem().contains("postgres")).findFirst().get();
        try {
            runCommand("DESCRIBE " + postgres.getSystem() + "." + postgres.getDb() + "." + postgres.getName() );
        } catch (Exception e) {
            log.warn("Flush not supported for Postgres: " + e.getMessage());
        }
        try {
            runCommand("DESCRIBE " + kafka.getSystem() + "." + kafka.getDb() + "." + kafka.getName() );
        } catch (Exception e) {
            log.warn("Flush not supported for Kafka: " + e.getMessage());
        }

        String select = String.join(", ", query.getSelectNames(true));
        String from = String.join(", ", query.getFrom().stream().map(t-> t.toString()).collect(Collectors.toList()));
        String where = (query.getWhere(true) != null) ? "WHERE " + query.getWhere(true) : "";
        if (query.getTimeout() != null) {
            where += where.isEmpty() ? "WHERE " : " AND ";
            where += String.format("from_unixtime(CAST(%s.timestamp AS BIGINT) / 1000)  BETWEEN from_unixtime(to_unixtime(NOW()) - %s) AND NOW()", kafka.getAlias(), query.getTimeout());
        }
        String limit = query.getLimit() == null ? "" : "LIMIT " + query.getLimit();
        String sql = String.format("SELECT %s FROM %s %s %s", select, from, where,  limit);
        return runCommand(sql);
    }

    public static void main(String[] args) {
        String sql = """
                SELECT\s
                    k.data,\s
                    p.cond4,\s
                    k.cond4,\s
                    p.data,\s
                    k.cond3,\s
                    k.timestamp
                FROM postgresql.public.random_data AS p
                JOIN kafka.random_data_topic.random_stream AS k
                  ON k.key = p.id\s
                 AND k.cond3 = p.cond4
                 AND k.cond1 = p.cond3
                 WHERE from_unixtime(CAST(k.timestamp AS BIGINT) / 1000)
                       BETWEEN from_unixtime(to_unixtime(NOW()) - 10)
                           AND NOW()
                LIMIT 10;
                """;
        PrintOutput.printResult(runCommand(sql));
        String query = """
                 SELECT k.data, p.cond4, k.cond4, p.data, k.cond3, k.timestamp
                FROM postgresql.public.random_data AS p,
                     kafka.random_data_topic.random_stream AS k
                WHERE k.key = p.id  AND k.cond3 = p.cond4 AND k.cond1 = p.cond3
            TIMEOUT 10;
            """;
        SqlQuerey sqlQuery = new SqlQuerey(query);
        final Table postgresTable = new Table("postgresql", "pgdb", "books_meta");
        final Table kafkaTable = new Table("kafka", "book_stream_output_topic", "book_stream");
        sqlQuery.setJoinSide(kafkaTable);
        sqlQuery.setJoinType(JoinType.JOIN);
        PrintOutput.printResult(execute(sqlQuery));
        log.info(query);
    }

}
