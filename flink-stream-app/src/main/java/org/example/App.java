package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class App {
    public static void main(String[] args) throws Exception {
        Configuration configuration = new Configuration();
        configuration.setString("rest.address", "localhost"); // REST-API Adresse
        configuration.setInteger("rest.port", 8081); // REST-API Port
        configuration.setInteger("taskmanager.numberOfTaskSlots", 4); // Anzahl der Task Slots
        configuration.setInteger("jobmanager.rpc.port", 6123); // JobManager RPC Port

        // Die Anzahl an Slots und Task-Managern wird aufeinander abgestimmt
        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(configuration)
                .setNumTaskManagers(2) // 2 Task-Manager
                .setNumSlotsPerTaskManager(2) // Jeder Task-Manager erhält 2 Slots (2*2=4)
                .build();

        MiniCluster miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();

        try {
            // StreamExecutionEnvironment wird erstellt
            final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(2); // Es wird sichergestellt, dass die Parallelität zu den verfügbaren Slots passt

            DataStream<Integer> sourceStream = env.addSource(new RandomBinaryGenerator());
            // Register table with catalog
            tEnv.executeSql("CREATE CATALOG myCatalog WITH ('type'='generic_in_memory')");
            tEnv.useCatalog("myCatalog");

            sourceStream.print().name("Console Sink");
            Table sourceTable = tEnv.fromDataStream(sourceStream,
                    Schema.newBuilder()
                            .column("f0", DataTypes.INT())
                            .build());

            // Ein einfacher Datenfluss mit Ausgabe
            sourceStream.print();

            JobSubmissionResult jobResult = miniCluster.submitJob(env.getStreamGraph().getJobGraph()).get();

            JobID jobId = jobResult.getJobID(); // Erhalten der JobID
            System.out.println("Flink-Job gestartet mit JobID: " + jobId);
            System.out.println("Flink-Cluster läuft...");
            System.out.println("Web UI verfügbar unter: http://localhost:8081");

            miniCluster.requestJobResult(jobId).get();
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            miniCluster.close();
        }
    }
}