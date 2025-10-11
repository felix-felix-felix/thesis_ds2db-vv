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

        //log.info("TrinoContainerExecutor executing:  " + query);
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
            log.info("Exit code: " + exitCode + ( exitCode == 0 ? "" : " " + output) );
        } catch (Exception e) {
            log.error(e.getMessage());
        }
        return output;
    }

    public static void main(String[] args) {
        String query = """
                SELECT p.id, k.cond3, k.timestamp, k.cond1
                FROM postgresql.public.random_data AS p,
                     kafka.random_data_topic.random_stream AS k
                WHERE k.key = p.id  AND k.cond1 = p.cond1 AND p.cond4 = 0 AND k.cond4 = 1
                LIMIT 151
            """;
       long start = System.currentTimeMillis();
        List<String> out = execute(query);
        long end = System.currentTimeMillis();
        for (String s : out) {
            System.out.println(s);
        }
        System.out.println(end - start);
        log.info(query);
    }

}
