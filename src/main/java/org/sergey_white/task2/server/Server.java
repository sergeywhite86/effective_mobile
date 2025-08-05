package org.sergey_white.task2.server;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Server {

    private final int port;
    private ServerSocket serverSocket;
    private final ExecutorService clientThreadPool;
    private volatile boolean isRunning;

    public Server(int port) {
        this.port = port;
        this.clientThreadPool = Executors.newCachedThreadPool();
        this.isRunning = true;
    }

    private void startInCurrentThread() {
        try {
            serverSocket = new ServerSocket(port);
            System.out.println("Server started on port " + port);

            while (isRunning) {
                Socket clientSocket = serverSocket.accept();
                System.out.println("Client connected: " + clientSocket.getRemoteSocketAddress());
                clientThreadPool.execute(new ClientHandler(clientSocket));
            }
        } catch (IOException e) {
            if (isRunning) {
                System.err.println("Server error: " + e.getMessage());
            }
        } finally {
            stopServer();
        }
    }

    public void stopServer() {
        isRunning = false;
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
            }
        } catch (IOException e) {
            System.err.println("Error closing server socket: " + e.getMessage());
        }
        clientThreadPool.shutdown();
        System.out.println("Server stopped");
    }

   public void start() {
       new Thread(() -> new Server(port).startInCurrentThread()).start();
   }

}