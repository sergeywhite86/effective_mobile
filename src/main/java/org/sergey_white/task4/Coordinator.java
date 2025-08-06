package org.sergey_white.task4;

import java.util.List;
import java.util.concurrent.*;

public class Coordinator {
    private final List<String> inputFiles;
    private final int numReduceTasks;
    private final int numWorkers;
    private final BlockingQueue<MapTask> mapTaskQueue = new LinkedBlockingQueue<>();
    private final BlockingQueue<ReduceTask> reduceTaskQueue = new LinkedBlockingQueue<>();
    private final ExecutorService executor;
    private final CountDownLatch mapPhaseLatch;
    private final CountDownLatch reducePhaseLatch;
    private volatile boolean mapPhaseCompleted = false;

    public Coordinator(List<String> inputFiles, int numReduceTasks, int numWorkers) {
        this.inputFiles = inputFiles;
        this.numReduceTasks = numReduceTasks;
        this.numWorkers = numWorkers;
        this.executor = Executors.newFixedThreadPool(numWorkers);
        this.mapPhaseLatch = new CountDownLatch(inputFiles.size());
        this.reducePhaseLatch = new CountDownLatch(numReduceTasks);

        for (int i = 0; i < inputFiles.size(); i++) {
            mapTaskQueue.add(new MapTask(i, inputFiles.get(i), numReduceTasks));
        }
    }

    public Task getTask() throws InterruptedException {
        Task task = mapTaskQueue.poll();
        if (task != null) {
            return task;
        }

        if (mapPhaseLatch.getCount() == 0 && !mapPhaseCompleted) {
            synchronized (this) {
                if (!mapPhaseCompleted) {
                    for (int i = 0; i < numReduceTasks; i++) {
                        reduceTaskQueue.add(new ReduceTask(i));
                    }
                    mapPhaseCompleted = true;
                }
            }
        }

        return reduceTaskQueue.poll();
    }

    public CountDownLatch getMapPhaseLatch() {
        return mapPhaseLatch;
    }

    public CountDownLatch getReducePhaseLatch() {
        return reducePhaseLatch;
    }

    public void start() throws InterruptedException {
        for (int i = 0; i < numWorkers; i++) {
            executor.execute(new Worker(this));
        }

        mapPhaseLatch.await();

        reducePhaseLatch.await();

        executor.shutdown();
        executor.awaitTermination(1, TimeUnit.MINUTES);
    }
}