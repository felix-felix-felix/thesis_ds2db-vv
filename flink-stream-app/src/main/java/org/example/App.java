
package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.AkkaOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.table.api.*;
        import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import java.net.URI;
public class App {
    public static void main(String[] args) throws Exception {
        String ipAddress = "127.0.0.1";
        String port = "8083-8089";
        Configuration configuration = new Configuration();

// REST and SQL Gateway Configuration
        configuration.setString(RestOptions.BIND_ADDRESS, ipAddress);
        configuration.setString(RestOptions.BIND_PORT, "0"); // Use dynamic port allocation

// Memory Configuration
        configuration.setString("taskmanager.memory.process.size", "4096m");
        configuration.setString("jobmanager.memory.process.size", "3200m");
        configuration.setString("taskmanager.memory.task.heap.size", "2024m");
        configuration.setString("taskmanager.memory.managed.size", "512m");

// Session Configuration
        configuration.setString("execution.runtime-mode", "streaming");
        configuration.setString("pipeline.name", "SQL Gateway Session");
        configuration.setString("sql-gateway.endpoint.rest.address", ipAddress);
        configuration.setString("sql-gateway.endpoint.rest.bind-port", "8083");
        configuration.setString("sql-gateway.endpoint.type", "rest");

        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(configuration)
                .setNumTaskManagers(2)
                .setNumSlotsPerTaskManager(4)
                .build();

        //MiniCluster miniCluster = new MiniCluster(miniClusterConfig);
        //miniCluster.start();

// Get actual REST endpoint
        //URI restAddress = miniCluster.getRestAddress().get();
        //System.out.println("Flink REST server is running on http://" + ipAddress + ":" + restAddress.getPort());

        try {TableEnvironment tEnv = TableEnvironment.create(EnvironmentSettings.newInstance()
                .inStreamingMode()
                .withConfiguration(configuration)
                .build());

// Enable DML sync for immediate execution
            tEnv.getConfig().set("table.dml-sync", "true");

// Create and use catalog
            tEnv.executeSql("CREATE CATALOG myCatalog WITH ('type'='generic_in_memory')");
            tEnv.useCatalog("myCatalog");


            // Create table using TableDescriptor
            TableDescriptor tableDescriptor = TableDescriptor.forConnector("datagen")
                    .schema(Schema.newBuilder()
                            .column("id", DataTypes.BIGINT())
                            .column("name", DataTypes.STRING())
                            .build())
                    .option("rows-per-second", "10")
                    .option("fields.id.min", "100")
                    .option("fields.id.max", "999")
                    .option("fields.name.length", "32")
                    .build();

            try {
                tEnv.createTable("stream_job", tableDescriptor);
                TableResult result = tEnv.executeSql("SELECT * FROM stream_job");
                result.print();
            } catch (Exception e) {
                System.err.println("Job execution failed: " + e.getMessage());
                throw e;
            }

        } finally {
          //  miniCluster.close();
        }
    }
}
