package org.example.connection.Executors;

import java.io.IOException;

public class ConnectionManager {

    private final ContainerConnection sqlClientConnection;
    private final ContainerConnection postgresConnection;
    private final ContainerConnection hiveConnection;

    public ConnectionManager() {
        this.sqlClientConnection = new ContainerConnection(
                "sql-client",
                getEnvOrDefault("SQL_CLIENT_HOST", "localhost"),
                Integer.parseInt(getEnvOrDefault("SQL_CLIENT_PORT", "8083"))
        );

        this.postgresConnection = new ContainerConnection(
                "postgres",
                getEnvOrDefault("POSTGRES_HOST", "localhost"),
                Integer.parseInt(getEnvOrDefault("POSTGRES_PORT", "5432"))
        );

        this.hiveConnection = new ContainerConnection(
                "hiveserver2",
                getEnvOrDefault("HIVE_HOST", "localhost"),
                Integer.parseInt(getEnvOrDefault("HIVE_PORT", "10000"))
        );
    }

    private String getEnvOrDefault(String key, String defaultValue) {
        String val = System.getenv(key);
        return val != null && !val.isEmpty() ? val : defaultValue;
    }

    public void connectAll() throws IOException {
        sqlClientConnection.connect();
        postgresConnection.connect();
        hiveConnection.connect();
    }

    public void closeAll() throws IOException {
        sqlClientConnection.close();
        postgresConnection.close();
        hiveConnection.close();
    }

    public ContainerConnection getSqlClientConnection() {
        return sqlClientConnection;
    }

    public ContainerConnection getPostgresConnection() {
        return postgresConnection;
    }

    public ContainerConnection getHiveConnection() {
        return hiveConnection;
    }
}
