package org.sergey_white.task1;

public class Main {
    private boolean isEvenTurn = true;
    private final Object mon = new Object();

    public static void main(String[] args) throws InterruptedException {
        Main main = new Main();
        main.printNumbersInTwoThreads(11);
        System.out.println("All print!!!");

    }

    private void printNumbersInTwoThreads(int n) throws InterruptedException {
        Thread printEven = printEven(n);
        Thread printOdd = printOdd(n);
        printEven.start();
        printOdd.start();
        printEven.join();
        printOdd.join();

    }

    private Thread printEven(int n) {
        Thread thread = new Thread(() -> {
            for (int i = 0; i < n; i += 2) {
                synchronized (mon) {
                    while (!isEvenTurn) {
                        try {
                            mon.wait();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    System.out.printf("%s : %d \n", Thread.currentThread().getName(), i);
                    isEvenTurn = false;
                    mon.notifyAll();
                }
            }
        });
        thread.setName("Thread Even print ");
        return thread;
    }

    private Thread printOdd(int n) {
        Thread thread = new Thread(() -> {
            for (int i = 1; i <= n; i += 2) {
                synchronized (mon) {
                    while (isEvenTurn) {
                        try {
                            mon.wait();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                    System.out.printf("%s : %d \n", Thread.currentThread().getName(), i);
                    isEvenTurn = true;
                    mon.notifyAll();
                }
            }
        });
        thread.setName("Thread Odd print");
        return thread;
    }
}