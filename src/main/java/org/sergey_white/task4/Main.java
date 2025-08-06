package org.sergey_white.task4;

import java.util.List;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        List<String> inputFiles = List.of("file1.txt", "file2.txt","file3.txt");
        int numReduceTasks = 1;
        int numWorkers = 4;

        Coordinator coordinator = new Coordinator(inputFiles, numReduceTasks, numWorkers);
        coordinator.start();

    }
}