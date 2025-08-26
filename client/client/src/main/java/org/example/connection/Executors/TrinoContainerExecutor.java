package org.example.connection.Executors;
import org.example.delegationEngine.DelegationEngine;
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

    public static List<String> execute(String query) {

        List<String> command = new ArrayList<>();
        command.add("docker");
        command.add("exec");
        command.add("-i");
        command.add("trino");
        command.add("trino");
        command.add("--execute");
        command.add(query);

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
                            .map(s -> s.replaceAll("^\"|\"$", "")) // regex: remove " at start or end
                            .collect(Collectors.toList());
                    String result = String.join(" | ", l);
                    output.add(result);
                }
            }

            int exitCode = process.waitFor();
            log.info("Exit code: " + exitCode);
        } catch (Exception e) {
            log.error(e.getMessage());
        }
        return output;
    }

    public static void main(String[] args) {
        String query = """
            SELECT *
            FROM postgres.public.books_meta AS psql
            JOIN kafka.default.book_stream AS kafka
              ON psql.book_id = kafka.book_id
            LIMIT 10;
            """;
        execute(query);
        log.info(query);
    }

}
