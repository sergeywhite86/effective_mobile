package org.sergey_white.task4;

import java.io.*;
import java.util.*;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class Worker implements Runnable {
    private final Coordinator coordinator;
    private final Map<String, Lock> fileLocks = new HashMap<>();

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

                try {
                    if (task instanceof MapTask) {
                        processMapTask((MapTask) task);
                        coordinator.getMapPhaseLatch().countDown();
                    } else {
                        processReduceTask((ReduceTask) task);
                        coordinator.getReducePhaseLatch().countDown();
                    }
                } catch (Exception e) {
                    System.err.println("Error processing task " + task.getTaskId() + ": " + e.getMessage());
                    if (task instanceof MapTask) {
                        cleanupMapTaskFiles((MapTask) task);
                        coordinator.getMapPhaseLatch().countDown();
                    } else {
                        coordinator.getReducePhaseLatch().countDown();
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Worker thread interrupted");
        }
    }

    private void processMapTask(MapTask task) throws IOException, InterruptedException {
        File file = new File(task.getFileName());
        if (!file.exists()) {
            throw new IOException("Map task " + task.getTaskId() + ": File " + task.getFileName() + " not found");
        }

        Map<Integer, List<Entry>> grouped = new HashMap<>();
        try (BufferedReader reader = new BufferedReader(new FileReader(file))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (Thread.currentThread().isInterrupted()) {
                    cleanupMapTaskFiles(task);
                    throw new InterruptedException("Map task interrupted");
                }
                List<Entry> keyValues = MapReduceFunctions.map(task.getFileName(), line + "\n");
                for (Entry kv : keyValues) {
                    int reduceId = Math.abs(kv.key().hashCode()) % task.getNumReduceTasks();
                    grouped.computeIfAbsent(reduceId, k -> new ArrayList<>()).add(kv);
                }
            }
        }

        for (Map.Entry<Integer, List<Entry>> entry : grouped.entrySet()) {
            int reduceId = entry.getKey();
            String fileName = "mr-" + task.getTaskId() + "-" + reduceId;
            Lock lock = fileLocks.computeIfAbsent(fileName, k -> new ReentrantLock());
            lock.lock();
            try (BufferedWriter writer = new BufferedWriter(new FileWriter(fileName, true))) {
                for (Entry kv : entry.getValue()) {
                    if (Thread.currentThread().isInterrupted()) {
                        cleanupMapTaskFiles(task);
                        throw new InterruptedException("Map task write interrupted");
                    }
                    writer.write(kv.key() + " " + kv.value() + "\n");
                }
                writer.flush();
            } finally {
                lock.unlock();
            }
            System.out.println("Map task " + task.getTaskId() + " wrote to " + fileName);
        }
    }

    private void processReduceTask(ReduceTask task) throws IOException, InterruptedException {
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
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException("Reduce task read interrupted");
                    }
                    String[] parts = line.split("\\s+", 2);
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
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Reduce task write interrupted");
                }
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

    private void cleanupMapTaskFiles(MapTask task) {
        File dir = new File(".");
        File[] files = dir.listFiles((d, name) -> name.startsWith("mr-" + task.getTaskId() + "-"));
        if (files != null) {
            for (File file : files) {
                if (!file.delete()) {
                    System.err.println("Failed to delete intermediate file: " + file.getName());
                }
            }
        }
    }
}