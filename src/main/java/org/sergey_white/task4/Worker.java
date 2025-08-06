package org.sergey_white.task4;

import java.io.*;
import java.util.*;

public class Worker implements Runnable {
    private final Coordinator coordinator;

    public Worker(Coordinator coordinator) {
        this.coordinator = coordinator;
    }

    @Override
    public void run() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                Task task = coordinator.getTask();
                if (task == null) {
                    break;
                }

                if (task instanceof MapTask) {
                    processMapTask((MapTask) task);
                    coordinator.getMapPhaseLatch().countDown();
                } else if (task instanceof ReduceTask) {
                    processReduceTask((ReduceTask) task);
                    coordinator.getReducePhaseLatch().countDown();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.err.println("Worker error: " + e.getMessage());
        }
    }

    private void processMapTask(MapTask task) throws IOException {
        // Проверяем существование файла
        File file = new File(task.getFileName());
        if (!file.exists()) {
            System.err.println("Map task " + task.getTaskId() + ": File " + task.getFileName() + " not found");
            return;
        }

        StringBuilder content = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
            String line;
            while ((line = reader.readLine()) != null) {
                content.append(line).append("\n");
            }
        }

        List<Entry> keyValues = MapReduceFunctions.map(task.getFileName(), content.toString());

        Map<Integer, List<Entry>> grouped = new HashMap<>();
        for (Entry kv : keyValues) {
            int reduceId = Math.abs(kv.key().hashCode()) % task.getNumReduceTasks();
            grouped.computeIfAbsent(reduceId, k -> new ArrayList<>()).add(kv);
        }

        for (Map.Entry<Integer, List<Entry>> entry : grouped.entrySet()) {
            int reduceId = entry.getKey();
            String fileName = "mr-" + task.getTaskId() + "-" + reduceId;
            try (BufferedWriter writer = new BufferedWriter(new FileWriter(fileName, true))) {
                for (Entry kv : entry.getValue()) {
                    writer.write(kv.key() + " " + kv.value() + "\n");
                }
                writer.flush();
            }
            System.out.println("Map task " + task.getTaskId() + " wrote to " + fileName);
        }
    }

    private void processReduceTask(ReduceTask task) throws IOException {
        File dir = new File(".");
        File[] files = dir.listFiles((d, name) -> name.startsWith("mr-") && name.endsWith("-" + task.getTaskId()));
        if (files == null || files.length == 0) {
            System.out.println("No files for reduce task " + task.getTaskId());
            return;
        }

        Map<String, List<String>> groupedValues = new HashMap<>();
        for (File file : files) {
            try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split(" ", 2);
                    if (parts.length >= 1) {
                        String key = parts[0];
                        String value = parts.length > 1 ? parts[1] : "";
                        groupedValues.computeIfAbsent(key, k -> new ArrayList<>()).add(value);
                    }
                }
            }
        }

        List<String> sortedKeys = new ArrayList<>(groupedValues.keySet());
        Collections.sort(sortedKeys);

        String outputFileName = "output-" + task.getTaskId();
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(outputFileName))) {
            for (String key : sortedKeys) {
                String result = MapReduceFunctions.reduce(key, groupedValues.get(key));
                writer.write(key + " " + result + "\n");
            }
            writer.flush();
        }

        System.out.println("Reduce task " + task.getTaskId() + " completed. Output: " + outputFileName);

        for (File file : files) {
            if (!file.delete()) {
                System.err.println("Failed to delete file: " + file.getName());
            }
        }
    }
}