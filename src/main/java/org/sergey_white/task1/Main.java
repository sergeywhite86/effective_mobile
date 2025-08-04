package org.sergey_white.task1;

public class Main {
    private boolean isEvenTurn = true;
    private final Object mon = new Object();

    public static void main(String[] args) {
        Main main = new Main();
        main.printNumbersInTwoThreads(10);
    }

    void printNumbersInTwoThreads(int n) {
        printEven(n);
        printOdd(n);
    }

    private void printEven(int n) {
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
        thread.start();
    }

    private void printOdd(int n) {
        Thread thread = new Thread(() -> {
            for (int i = 1; i < n; i += 2) {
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
        thread.start();
    }
}