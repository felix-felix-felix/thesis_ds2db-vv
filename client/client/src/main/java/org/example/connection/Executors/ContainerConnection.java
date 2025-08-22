package org.example.connection.Executors;


import java.io.IOException;
import java.io.OutputStream;
import java.io.InputStream;
import java.net.Socket;

public class ContainerConnection {
    private final String containerName;
    private final String ipAddress;
    private final int port;
    private Socket socket;
    private OutputStream out;
    private InputStream in;

    public ContainerConnection(String containerName, String ipAddress, int port) {
        this.containerName = containerName;
        this.ipAddress = ipAddress;
        this.port = port;
    }

    public void connect() throws IOException {
        socket = new Socket(ipAddress, port);
        out = socket.getOutputStream();
        in = socket.getInputStream();
        System.out.println("Connected to " + containerName + " at " + ipAddress + ":" + port);
    }

    public void send(String message) throws IOException {
        if (out != null) {
            out.write(message.getBytes());
            out.flush();
        }
    }

    public String receive() throws IOException {
        if (in == null) return null;
        byte[] buffer = new byte[1024];
        int read = in.read(buffer);
        return read > 0 ? new String(buffer, 0, read) : null;
    }

    public void close() throws IOException {
        if (socket != null) socket.close();
    }

    public String getContainerName() { return containerName; }
    public String getIpAddress() { return ipAddress; }
    public int getPort() { return port; }
}
