package org.sergey_white.task2;


import org.sergey_white.task2.client.Client;
import org.sergey_white.task2.server.Server;

public class Main {
    public static void main(String[] args)  {
        Server server = new Server(8189);
        Client client = new Client("localhost", 8189);
        server.start();
        client.start();
    }
}