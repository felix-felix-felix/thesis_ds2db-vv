package org.example;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobSubmissionResult;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import static org.apache.flink.table.api.Expressions.$;

public class App {
    public static void main(String[] args) throws Exception {

        String ip_address = "127.0.0.1";
        int port = 8081;
        Configuration configuration = new Configuration();

        configuration.setString("rest.address", ip_address); // REST-API Adresse
        configuration.setInteger("rest.port", port); // REST-API Port
        configuration.setInteger("taskmanager.numberOfTaskSlots", 4); // Anzahl der Task Slots
        configuration.setInteger("jobmanager.rpc.port", 6123); // JobManager RPC Port

        MiniClusterConfiguration miniClusterConfig = new MiniClusterConfiguration.Builder()
                .setConfiguration(configuration)
                .setNumTaskManagers(2)
                .setNumSlotsPerTaskManager(2)
                .build();

        MiniCluster miniCluster = new MiniCluster(miniClusterConfig);
        miniCluster.start();

        try {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setParallelism(2);
            DataStream<Integer> sourceStream = env.addSource(new RandomBinaryGenerator());


            // Ein einfacher Datenfluss mit Ausgabe

            sourceStream.print();

            StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

            tableEnv.executeSql(
                    "CREATE TABLE stream_job (" +
                            "  id INT" +
                            ") WITH (" +
                            "  'connector' = 'jdbc'," +
                            "  'url' = 'jdbc:postgresql://dbhost:5432/postgresdb'," +
                            "  'table-name' = 'stream_job'," +
                            "  'username' = 'Felix'," +
                            "  'password' = 'Password'" +
                            ")"
            );

            Table sourceTable = tableEnv.fromValues(sourceStream, $("id"));

            sourceTable.executeInsert("stream_job");


            JobSubmissionResult jobResult = miniCluster.submitJob(env.getStreamGraph().getJobGraph()).get();

            JobID jobId = jobResult.getJobID(); // Erhalten der JobID
            System.out.println("Flink-Job gestartet mit JobID: " + jobId);
            System.out.println("Flink-Cluster läuft...");
            System.out.println("Web UI verfügbar unter: http://" + ip_address + ":" + port);

            miniCluster.requestJobResult(jobId).get();
        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            // Sicherstellen, dass der MiniCluster ordnungsgemäß bereinigt wird
            miniCluster.close();
        }
    }
}