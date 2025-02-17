package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.AkkaOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.runtime.rest.RestServerEndpointConfiguration;
import java.net.URI;

public class App {
    public static Table createFlinkDatagenTable(TableEnvironment tEnv) {
        try {
            // Create a table from a DataGen source
            tEnv.executeSql(
                    "CREATE TABLE FlinkDatagenTable (" +
                            "  id BIGINT, " +
                            "  name STRING " +
                            ") WITH ('connector' = 'datagen', 'rows-per-second' = '1', 'fields.id.min' = '100', 'fields.id.max' = '999', 'fields.name.length' = '32')"
            );
            Table flinkDatagenTable = tEnv.from("FlinkDatagenTable");
            return flinkDatagenTable;
        } catch (Exception e) {
            System.out.println(e);
            return null;
        }
    }

    public static Table registerPsqlTable(TableEnvironment tEnv, String ipAdress, String port, String username, String password,  String tableName) throws Exception {
        try {
            // Create JDBC source table
            Table jdbcTable = tEnv.from(
                    TableDescriptor.forConnector("jdbc")
                            .schema(Schema.newBuilder()
                                    .column("id", DataTypes.BIGINT())
                                    .column("name", DataTypes.STRING())
                                    .build())
                            .option("url", "jdbc:postgresql://" + ipAdress + ":" + port )
                            .option("driver","org.postgresql.Driver")
                            .option("table-name", tableName)
                            .option("username", username)
                            .option("password", password)
                            .build());

            // Register JDBC table as a temporary view
            tEnv.createTemporaryView("jdbc_source", jdbcTable);
            return jdbcTable;
        } catch (Exception e) {
            System.out.println(e);
            return null;
        }
    }

    public static void main(String[] args) throws Exception {
        String ipAddress = "127.0.0.1";
        int port = 8083;
        Configuration configuration = new Configuration();

        // REST endpoint configuration
        configuration.setString(RestOptions.BIND_ADDRESS, ipAddress);
        configuration.setString(RestOptions.BIND_PORT, "8082-8090");
        //configuration.setInteger(RestOptions.PORT, 8083);

        configuration.setString("sql-gateway.endpoint.rest.bind-address", ipAddress);
        configuration.setString("sql-gateway.endpoint.rest.bind-port", "8083");
        String jdbcUrl = "jdbc:flink://" + ipAddress + ":8083";

        // SQL Gateway endpoint settings
        configuration.setString("sql-gateway.endpoint.rest.address", ipAddress);
        configuration.setInteger("sql-gateway.endpoint.rest.port", 8083);
        configuration.setString("sql-gateway.endpoint.type", "rest");

        configuration.setString(AkkaOptions.ASK_TIMEOUT, "5 min");
        configuration.setInteger("taskmanager.memory.process.size", 1024);
        configuration.setString("session.idle-timeout", "1d");
        configuration.setString("session.check-interval", "1h");
        configuration.setInteger("session.max-count", 1000000);
        configuration.setString("server.jvm_args", "-Xmx2018m -Xms1024m --add-opens java.base/java.security=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED");

        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(configuration)
                .setNumTaskManagers(2)
                .setNumSlotsPerTaskManager(4)
                .build();

        MiniCluster miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();
        URI restAddress = miniCluster.getRestAddress().get();
        int selectedPort = restAddress.getPort();
        System.out.println("Flink is running on " + jdbcUrl);

        try {
            // Creating StreamExecutionEnvironment and StreamTableEnvironment
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(4);
            TableEnvironment tEnv = StreamTableEnvironment.create(env);

            /*
            // Registering a catalog and using it
            String postgresIpAdresse = "";
            String postgresPort = "";
            tEnv.executeSql("CREATE CATALOG myCatalog WITH ('type' = 'jdbc',\n" +
                    "  'default-database' = 'my_database',\n" +
                    "  'username' = 'Felix',\n" +
                    "  'password' = 'Passwort',\n" +
                    "  'base-url' = 'jdbc:postgresql://" + postgresIpAdresse + ":" + postgresPort + "')" );
            tEnv.useCatalog("myCatalog");
            */
            // Create a table from a DataGen source
            tEnv.executeSql(
                    "CREATE TABLE FlinkDatagenTable (" +
                            "  id BIGINT, " +
                            "  name STRING " +
                            ") WITH ('connector' = 'datagen', 'rows-per-second' = '1', 'fields.id.min' = '100', 'fields.id.max' = '999', 'fields.name.length' = '32')"
            );
            Table flinkDatagenTable = tEnv.from("FlinkDatagenTable");


            // Convert the table to a DataStream and print the result
            //DataStream<Row> dataStream = ((StreamTableEnvironment) tEnv).toDataStream(result);
            //dataStream.print();
            // Execute the job
            //JobGraph jobGraph = env.getStreamGraph(dataStream.getTransformation().isParallelismConfigured()).getJobGraph();
            //JobID jobId = miniCluster.submitJob(jobGraph).get().getJobID();
            flinkDatagenTable.execute().print();
            //System.out.println("Flink Job started with JobID: " + jobId);
            System.out.println("Flink Cluster running at: http://" + ipAddress + ":" + selectedPort);
            System.out.println("Press Enter to stop...");
            System.in.read();
        } finally {
            // Closing the cluster
            miniCluster.close();
        }
    }
}

