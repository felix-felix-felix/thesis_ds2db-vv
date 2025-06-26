package org.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineInputFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;
//import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

import java.util.Properties;
import java.util.Random;

public class App {
    public static class RateLimiterMapFunction implements MapFunction<String, String> {
        private final long delayMillis;

        public RateLimiterMapFunction(long delayMillis) {
            this.delayMillis = delayMillis;
        }

        @Override
        public String map(String value) throws Exception {
            Thread.sleep(delayMillis);
            return value;
        }
    }
    public static class MetadataMapper extends RichMapFunction<String, Tuple4<String, String, Long, String>> {
        private transient long lineNumber;
        private final String author;
        private final String title;

        public MetadataMapper(String author, String title) {
            this.author = author;
            this.title = title;
        }

        @Override
        public void open(Configuration parameters) {
            this.lineNumber = 0L;
        }

        @Override
        public Tuple4<String, String, Long, String> map(String value) {
            return Tuple4.of(author, title, lineNumber++, value);
        }
    }

    public static DataStream<Tuple4<String, String, Long, String>> getBookStream(StreamExecutionEnvironment env, String filePath, String author, String title) {
        FileSource<String> fileSource = FileSource.forRecordStreamFormat(
                new TextLineInputFormat(), new Path(filePath)
        ).build();

        DataStream<String> text = env.fromSource(
                fileSource,
                WatermarkStrategy.noWatermarks(),
                "file-input"
        );


        DataStream<String> throttled = text.map(new RateLimiterMapFunction(100));

        // Map each line to (author, title, lineNumber, lineText)
        DataStream<Tuple4<String, String, Long, String>> stream = throttled.map(
                new MetadataMapper(author, title)
        );
        return stream;
    }
    private static String buildPath(String basePath, String fileName) {
        if (!basePath.endsWith("/")) {
            basePath += "/";
        }
        return basePath + fileName;
    }


    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        //StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

        // Base path from env variable or fallback
        String basePath = System.getenv().getOrDefault("FLINK_DATA_PATH", "file:///data/flink_data/");

        DataStream<Tuple4<String, String, Long, String>> war_and_peace_stream = getBookStream(
                env,
                buildPath(basePath, "war_and_peace.txt"),
                "Leo Tolstoy",
                "War and Peace"
        );

        DataStream<Tuple4<String, String, Long, String>> brothers_karamazov_stream = getBookStream(
                env,
                buildPath(basePath, "brothers_karamazov.txt"),
                "Fyodor Dostoyevsky",
                "The Brothers Karamazov"
        );

        DataStream<Tuple4<String, String, Long, String>> the_idiot_stream = getBookStream(
                env,
                buildPath(basePath, "the_idiot.txt"),
                "Fyodor Dostoyevsky",
                "The Idiot"
        );

        DataStream<Tuple4<String, String, Long, String>> crime_and_punishment_stream = getBookStream(
                env,
                buildPath(basePath, "crime_and_punishment.txt"),
                "Fyodor Dostoyevsky",
                "Crime and Punishment"
        );

        DataStream<Tuple4<String, String, Long, String>> ulysses_stream = getBookStream(
                env,
                buildPath(basePath, "ulysses.txt"),
                "James Joyce",
                "Ulysses"
        );

        DataStream<Tuple4<String, String, Long, String>> moby_dick_stream = getBookStream(
                env,
                buildPath(basePath, "moby_dick.txt"),
                "Herman Melville",
                "Moby Dick"
        );

        DataStream<Tuple4<String, String, Long, String>> peloponnesian_war_stream = getBookStream(
                env,
                buildPath(basePath, "the_history_of_the_peloponnesian_war.txt"),
                "Thucydides",
                "The History of the Peloponnesian War"
        );

        DataStream<Tuple4<String, String, Long, String>> herodotus_stream = getBookStream(
                env,
                buildPath(basePath, "the_history_of_herodotus—volume_1.txt"),
                "Herodotus",
                "The History of Herodotus — Volume 1"
        );

        DataStream<Tuple4<String, String, Long, String>> jinetes_apocalipsis_stream = getBookStream(
                env,
                buildPath(basePath, "los_cuatro_jinetes_del_apocalipsis.txt"),
                "Vicente Blasco Ibáñez",
                "Los Cuatro Jinetes del Apocalipsis"
        );


        // Union all book streams into one
        DataStream<Tuple4<String, String, Long, String>> stream = war_and_peace_stream
                .union(brothers_karamazov_stream)
                .union(the_idiot_stream)
                .union(crime_and_punishment_stream)
                .union(ulysses_stream)
                .union(moby_dick_stream)
                .union(peloponnesian_war_stream)
                .union(herodotus_stream)
                .union(jinetes_apocalipsis_stream);


        DataStream<String> stringStream = stream
                .map(tuple -> String.format("%s,%s,%d,%s", tuple.f0, tuple.f1, tuple.f2, tuple.f3));

        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "kafka:9092");

        FlinkKafkaProducer<String> kafkaSink = new FlinkKafkaProducer<>(
                "flink-output-topic",
                new SimpleStringSchema(),
                properties
        );

        stringStream.addSink(kafkaSink);

        stringStream.print();


        env.execute("CSV Streaming Job");
    }
}
