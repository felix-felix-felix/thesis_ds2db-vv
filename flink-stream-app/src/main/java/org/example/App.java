package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;


public class App {
    public static void main(String[] args) throws Exception {
        String ip_address = "127.0.0.1";
        int port = 8083;
        Configuration configuration = new Configuration();
        configuration.setString("rest.address", ip_address);
        configuration.setInteger("rest.port", port);
        configuration.setInteger("taskmanager.numberOfTaskSlots", 4);
        configuration.setInteger("taskmanager.memory.process.size", 1024);
        configuration.setString("table.exec.resource.default-parallelism", "1");
        configuration.setBoolean("table.dynamic-table-options.enabled", true);
        configuration.setString("restart-strategy", "fixed-delay");
        configuration.setString("restart-strategy.fixed-delay.attempts", "3");
        configuration.setString("restart-strategy.fixed-delay.delay", "10s");

        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(configuration)
                .setNumTaskManagers(1)
                .setNumSlotsPerTaskManager(1)
                .build();

        MiniCluster miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();

        try {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
            env.setParallelism(1);

            // Add source stream
            //DataStream<Integer> sourceStream = env.fromElements(1, 2, 3, 4, 5);
            DataStream<Integer> sourceStream = env.addSource(new RandomBinaryGenerator());
            // Register table with catalog
            tEnv.executeSql("CREATE CATALOG myCatalog WITH ('type'='generic_in_memory')");
            tEnv.useCatalog("myCatalog");

            sourceStream.print().name("Console Sink");
            Table sourceTable = tEnv.fromDataStream(sourceStream,
                    Schema.newBuilder()
                            .column("f0", DataTypes.INT())
                            .build());

            tEnv.createTemporaryView("stream_job", sourceTable);

            // Execute the job
            JobGraph jobGraph = env.getStreamGraph().getJobGraph();
            JobID jobId = miniCluster.submitJob(jobGraph).get().getJobID();

            System.out.println("Flink-Job started with JobID: " + jobId);
            System.out.println("Flink-Cluster running at: http://" + ip_address + ":" + port);
            System.out.println("Press Enter to stop");
            System.in.read();

        } finally {
            miniCluster.close();
        }
    }
}