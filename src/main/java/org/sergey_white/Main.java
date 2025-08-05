package org.sergey_white;


import org.sergey_white.task3.RingBuffer;

public class Main {
    public static void main(String[] args) {

        RingBuffer<Integer> buffer = new RingBuffer<>(20);

        new Thread(() -> {
            for (int i = 0; i < 20; i++) {
                buffer.put(i);
                System.out.println("Put: " + i);
            }
        }).start();

        new Thread(() -> {
            for (int i = 0; i < 10; i++) {
                System.out.println("Get: " + buffer.get());
            }
        }).start();

        new Thread(() -> {
            for (int i = 0; i < 10; i++) {
                System.out.println("Get: " + buffer.get());
            }
        }).start();

    }

}