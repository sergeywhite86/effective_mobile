package org.sergey_white.task4;

public abstract class Task {
    protected final int taskId;

    public Task(int taskId) {
        this.taskId = taskId;
    }

    public int getTaskId() {
        return taskId;
    }
}