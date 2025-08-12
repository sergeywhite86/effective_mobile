package org.sergey_white.task2.client;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.Scanner;

public class Client {
    private final String serverAddress;
    private final int serverPort;

    public Client(String serverAddress, int serverPort) {
        this.serverAddress = serverAddress;
        this.serverPort = serverPort;
    }

    public void start() {
        try (Socket socket = new Socket(serverAddress, serverPort);
             DataInputStream in = new DataInputStream(socket.getInputStream());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             Scanner scanner = new Scanner(System.in)) {

            System.out.println("Connected to server at " + socket.getRemoteSocketAddress());
            System.out.println("Type messages to send to server (type 'exit' to quit):");

            Thread responseThread = new Thread(() -> {
                try {
                    while (!socket.isClosed()) {
                        String serverMessage = in.readUTF();
                        System.out.println("Server response: " + serverMessage);
                    }
                } catch (IOException e) {
                    if (!socket.isClosed()) {
                        System.out.println("Connection with server lost");
                    }
                }
            });
            responseThread.start();

            while (true) {
                String message = scanner.nextLine();
                if ("exit".equalsIgnoreCase(message)) {
                    break;
                }
                out.writeUTF(message);
                out.flush();
            }

            stopThread(responseThread);
        } catch (IOException e) {
            System.err.println("Client error: " + e.getMessage());
        }

    }

    private void stopThread(Thread thread) {
        System.out.println("Client stopped");
        thread.interrupt();
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Interrupted while joining response thread: " + e.getMessage());
        }
    }

}