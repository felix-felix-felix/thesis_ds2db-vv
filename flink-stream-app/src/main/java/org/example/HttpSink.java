package org.example;

import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;

public class HttpSink implements SinkFunction<String> {

    private final String endpointUrl;

    public HttpSink(String endpointUrl) {
        this.endpointUrl = endpointUrl;
    }

    @Override
    public void invoke(String value, Context context) throws Exception {
        URL url = new URL(endpointUrl);
        HttpURLConnection connection = (HttpURLConnection) url.openConnection();
        connection.setRequestMethod("POST");
        connection.setDoOutput(true);
        connection.setRequestProperty("Content-Type", "application/json");

        try (OutputStream os = connection.getOutputStream()) {
            os.write(value.getBytes());
            os.flush();
        }

        int responseCode = connection.getResponseCode();
        if (responseCode != HttpURLConnection.HTTP_OK) {
            throw new RuntimeException("Failed to send data: " + responseCode);
        }
    }
}
