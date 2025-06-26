package org.example.connection;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;

public class ScriptRunner {

    public static void runScript(QueryExecutor executor, String filePath) throws Exception {
        runScript(executor, filePath, false);
    }
    public static void runScript(QueryExecutor executor, String filePath, boolean closeAfterRun) throws Exception {
        executor.connect();
        try (BufferedReader reader = new BufferedReader(new FileReader(filePath))) {
            StringBuilder sb = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                sb.append(line);
                if (line.trim().endsWith(";")) {
                    String sql = sb.toString().trim();
                    sql = sql.substring(0, sql.length() - 1); // remove semicolon
                    System.out.println("Executing:\n" + sql);
                    executor.execute(sql);
                    sb.setLength(0); // reset
                } else {
                    sb.append(" ");
                }
            }
        } finally {
            if (closeAfterRun) {
                executor.close();
            }
        }
    }
}
