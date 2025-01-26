package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class App {

    public static class GeneratorSource implements SourceFunction<String> {
        private volatile boolean isRunning = true;

        @Override
        public void run(SourceFunction.SourceContext<String> ctx) throws Exception {
            while (isRunning) {
                ctx.collect("Generated data");
                Thread.sleep(1000);
            }
        }

        @Override
        public void cancel() {
            isRunning = false;
        }
    }

    public static void main(String[] args) throws Exception {
        String ipAddress = "127.0.0.1";
        int port = 8083;
        Configuration configuration = new Configuration();

        // Setting up the configuration
        configuration.setString("rest.address", ipAddress);
        configuration.setInteger("rest.port", port);
        configuration.setInteger("taskmanager.numberOfTaskSlots", 4);
        configuration.setInteger("taskmanager.memory.process.size", 1024);
        configuration.setString("table.exec.resource.default-parallelism", "1");
        configuration.setBoolean("table.dynamic-table-options.enabled", true);
        configuration.setString("restart-strategy", "fixed-delay");
        configuration.setString("restart-strategy.fixed-delay.attempts", "3");
        configuration.setString("restart-strategy.fixed-delay.delay", "10s");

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
            env.setParallelism(1);

            // Adding a source stream
            GeneratorFunction<Long, String> generatorFunction = new GeneratorFunction<Long, String>() {
                @Override
                public String map(Long index) {
                    return "Number: " + index;
                }
            };

            long numberOfRecords = 1000;
            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            Class clazz = classLoader.loadClass("org.example.DataGenerator");
            Object obj = clazz.newInstance();
            DataStreamSource<String> sourceStream = env.addSource((SourceFunction<String>) obj);

            // Registering a catalog and using it
            tEnv.executeSql("CREATE CATALOG myCatalog WITH ('type'='generic_in_memory')");
            tEnv.useCatalog("myCatalog");

            // Printing the stream to console
            sourceStream.print().name("Console Sink");

            // Converting DataStream to Table and creating a temporary view
            Table sourceTable = tEnv.fromDataStream(sourceStream,
                    Schema.newBuilder()
                            .column("f0", DataTypes.INT())
                            .build());
            tEnv.createTemporaryView("stream_job", sourceTable);

            // Executing the job and starting the Flink cluster
            JobGraph jobGraph = env.getStreamGraph().getJobGraph();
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