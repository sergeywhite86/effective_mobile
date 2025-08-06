package org.sergey_white.task4;

public class MapTask extends Task {
    private final String fileName;
    private final int numReduceTasks;

    public MapTask(int taskId, String fileName, int numReduceTasks) {
        super(taskId);
        this.fileName = fileName;
        this.numReduceTasks = numReduceTasks;
    }

    public String getFileName() {
        return fileName;
    }

    public int getNumReduceTasks() {
        return numReduceTasks;
    }
}