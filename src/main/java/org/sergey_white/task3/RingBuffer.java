package org.sergey_white.task3;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

public class RingBuffer<T> {
    private final T[] buffer;
    private final int defaultCapacity = 16;
    private int headIndex = 0;
    private int tailIndex = 0;
    private boolean isFull = false;
    private final AtomicBoolean isClosed = new AtomicBoolean(false);

    @SuppressWarnings("unchecked")
    public RingBuffer(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Capacity must be positive");
        }
        this.buffer = (T[]) new Object[capacity];
    }

    @SuppressWarnings("unchecked")
    public RingBuffer() {
        this.buffer = (T[]) new Object[defaultCapacity];
    }

    public synchronized void put(T item)  {
        if (isClosed.get()) {
            throw new IllegalStateException("Buffer is closed");
        }

        while (isFull) {
            System.out.println("Buffer full, waiting...");
            try {
                wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        buffer[tailIndex] = item;
        tailIndex = (tailIndex + 1) % buffer.length;
        isFull = (tailIndex == headIndex);
        notifyAll();
    }

    public synchronized T get()  {
        while (isEmpty() && !isClosed.get()) {
            try {
                wait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        if (isEmpty() && isClosed.get()) {
            return null;
        }

        T item = buffer[headIndex];
        buffer[headIndex] = null;
        headIndex = (headIndex + 1) % buffer.length;
        isFull = false;
        notifyAll();

        return item;
    }

    public synchronized void clear() {
        Arrays.fill(buffer, null);
        headIndex = 0;
        tailIndex = 0;
        isFull = false;
        notifyAll();
    }

    public synchronized void close() {
        isClosed.set(true);
        notifyAll();
    }

    public synchronized boolean isEmpty() {
        return !isFull && headIndex == tailIndex;
    }

    public synchronized int size() {
        if (isFull) {
            return buffer.length;
        }
        return (tailIndex >= headIndex) ? (tailIndex - headIndex) : (buffer.length - headIndex + tailIndex);
    }

    @Override
    public synchronized String toString() {
        T[] copy = Arrays.copyOf(buffer, buffer.length);
        return String.format("Buffer: %s | Size: %d/%d | %s",
                Arrays.toString(copy),
                size(),
                buffer.length,
                isClosed.get() ? "CLOSED" : "OPEN"
        );
    }
}