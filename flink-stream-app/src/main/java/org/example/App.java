package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

public class App {

    public static void main(String[] args) throws Exception {
        String ipAddress = "127.0.0.1";
        int port = 8083;
        Configuration configuration = new Configuration();

        // Setting up the configuration
        configuration.setString("rest.address", ipAddress);
        configuration.setInteger("rest.port", port);
        configuration.setInteger("taskmanager.memory.process.size", 1024);
        //configuration.setInteger("taskmanager.numberOfTaskSlots",1);
        configuration.setString("table.exec.resource.default-parallelism", "1");
        configuration.setBoolean("table.dynamic-table-options.enabled", true);
        configuration.setString("restart-strategy", "fixed-delay");
        configuration.setString("restart-strategy.fixed-delay.attempts", "3");
        configuration.setString("restart-strategy.fixed-delay.delay", "10s");
        configuration.setString("akka.ask.timeout", "60 s");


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
            TableEnvironment tEnv = StreamTableEnvironment.create(env);
            // Fully programmatic
            //tEnv.fromValues(1).execute().print();

            //StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

            // -- Create a table from a DataGen source

            // By default, the source is unbounded.

            Table table =
                    tEnv.from(
                            TableDescriptor.forConnector("datagen")
                                    .schema(
                                            Schema.newBuilder()
                                                    .column("id", DataTypes.BIGINT())
                                                    .column("name", DataTypes.STRING())
                                                    .build())
                                    .option("rows-per-second", "10")
                                    .option("fields.id.min", "100")
                                    .option("fields.id.max", "999")
                                    .option("fields.name.length", "32")
                                    .build());

            // Registering a catalog and using it
            tEnv.executeSql("CREATE CATALOG myCatalog WITH ('type'='generic_in_memory')");
            tEnv.useCatalog("myCatalog");
            tEnv.createTemporaryView("stream_job", table);
            // -- Print locally while staying in Table API

            //table.execute().print();
            // Executing the job and starting the Flink cluster
            DataStream<Row> dataStream = ((StreamTableEnvironment) tEnv).toDataStream(table);
            JobGraph jobGraph = env.getStreamGraph(dataStream.getTransformation().isParallelismConfigured()).getJobGraph();
            //JobGraph jobGraph = env.getStreamGraph().getJobGraph();
            JobID jobId = miniCluster.submitJob(jobGraph).get().getJobID();

            System.out.println("Flink Job started with JobID: " + jobId);
            System.out.println("Flink Cluster running at: http://" + ipAddress + ":" + port);
            System.out.println("Press Enter to stop...");
            System.in.read();

        } finally {
            // Closing the cluster
            miniCluster.close();
        }

    }
}