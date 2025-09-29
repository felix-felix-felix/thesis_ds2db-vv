package org.example.util;
import org.example.conf.Config;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;

public class TraficCaptures {
    private static final org.slf4j.Logger log = LoggerFactory.getLogger(TraficCaptures.class);
    private static Config config = new Config();
    private static final String host = config.getSniffer().getHost();
    private static final int port = config.getSniffer().getPort();
    private static final String baseUrl = "http://" + host + ":" + port + "/";

    private static String sendPost(String targetUrl) throws IOException {
        URL url = new URL(targetUrl);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("POST");
        conn.setDoOutput(true);

        int responseCode = conn.getResponseCode();
        BufferedReader in = new BufferedReader(
                new InputStreamReader(conn.getInputStream()));
        String inputLine;
        StringBuilder response = new StringBuilder();

        while ((inputLine = in.readLine()) != null) {
            response.append(inputLine);
        }
        in.close();

        return "Response Code: " + responseCode + ", Body: " + response.toString();
    }

    public static int startCapture() {
        try {
            String startResponse = sendPost(baseUrl + "/start");
            log.info("Start response: " + startResponse);
        } catch (Exception e) {
            log.error(e.getMessage());
            return -1;
        }
        return 0;
    }

    public static int stopCapture() {
        try {
            String stopResponse = sendPost(baseUrl + "/stop");
            log.info("Stop response: " + stopResponse);
        } catch (Exception e) {
            log.error(e.getMessage());
            return -1;
        }
        return 0;
    }
    public static void main(String[] args) {
        TraficCaptures tc = new TraficCaptures();
        tc.stopCapture();
    }
}
