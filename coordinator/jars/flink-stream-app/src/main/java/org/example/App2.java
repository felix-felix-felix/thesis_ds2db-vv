//package org.example;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

public class App2 {

    public static void main(String[] args) throws Exception {
        String ipAddress = "127.0.0.1";
        int port = 8083;
        Configuration configuration = new Configuration();

        // Setting up the configuration
        configuration.setString("rest.address", ipAddress);
        configuration.setInteger("rest.port", port);
        configuration.setInteger("taskmanager.memory.process.size", 1024);

        // MiniCluster configuration
        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(configuration)
                .setNumTaskManagers(1)
                .setNumSlotsPerTaskManager(1)
                .build();

        MiniCluster miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();

        try {
            // Creating StreamExecutionEnvironment and StreamTableEnvironment
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

            // Create DataGen source table
            Table dataGenTable = tEnv.from(
                    TableDescriptor.forConnector("datagen")
                            .schema(Schema.newBuilder()
                                    .column("id", DataTypes.BIGINT())
                                    .column("name", DataTypes.STRING())
                                    .build())
                            .option("rows-per-second", "10")
                            .option("fields.id.min", "100")
                            .option("fields.id.max", "999")
                            .option("fields.name.length", "32")
                            .build());

            // Register DataGen table as a temporary view
            tEnv.createTemporaryView("data_gen_source", dataGenTable);

            // Create JDBC source table
            Table jdbcTable = tEnv.from(
                    TableDescriptor.forConnector("jdbc")
                            .schema(Schema.newBuilder()
                                    .column("id", DataTypes.BIGINT())
                                    .column("name", DataTypes.STRING())
                                    .build())
                            .option("url", "jdbc:postgresql://localhost:5432/stream_db")
                            .option("driver","org.postgresql.Driver")
                            .option("table-name", "stream_job")
                            .option("username", "Felix")
                            .option("password", "Password")
                            .build());

            // Register JDBC table as a temporary view
            tEnv.createTemporaryView("jdbc_source", jdbcTable);

            // Example query combining both sources (you can modify this as needed)
            Table result = tEnv.sqlQuery(
                    "SELECT d.id, d.name FROM data_gen_source d " +
                            "JOIN jdbc_source j ON d.id = j.id");

            // Convert result to DataStream and print it
            DataStream<Row> resultStream = tEnv.toDataStream(result);
            resultStream.print();

            // Execute the job and start the Flink cluster
            env.execute("Flink Job with DataGen and JDBC Sources");

        } finally {
            // Closing the cluster
            miniCluster.close();
        }
    }
}
