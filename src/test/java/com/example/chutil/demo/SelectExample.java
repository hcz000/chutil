package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Select;

public class SelectExample {
    public static void main(String[] args) throws InterruptedException {
        // 用 buffered channel 避免生产者阻塞导致 JVM 无法退出
        Channel<Integer> ch1 = new Channel<>(1);
        Channel<String> ch2 = new Channel<>(2);

        // 模拟生产者
        new Thread(() -> {
            try {
                Thread.sleep(1000);
                ch1.send(42);
                ch1.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        new Thread(() -> {
            try {
                Thread.sleep(500);
                ch2.send("Hello");
                ch2.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        // Select 等待多个channel
        Select.SelectResult<?> result = Select.select(
            Select.SelectCase.receive(ch1),
            Select.SelectCase.receive(ch2),
            Select.SelectCase.defaultCase()
        );
        System.out.println("Selected case: " + result.getIndex());
        System.out.println("Value: " + result.getValue());
        System.out.println("OK: " + result.isOk());
    }
}