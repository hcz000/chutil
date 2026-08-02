package com.example.chutil.demo;

import com.example.chutil.util.Channel;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 多生产者 / 多消费者 demo。
 * <p>
 * 演示：
 * <ul>
 *   <li>多个并发生产者向同一 channel 写入（验证 send 的线程安全）</li>
 *   <li>多个并发消费者从同一 channel 读取（验证 receive 的线程安全）</li>
 *   <li>通过 close 广播"生产结束"信号；消费者读到 null 时有序退出</li>
 *   <li>对每个元素的 produce / consume 事件做全局计数并校验一致性</li>
 * </ul>
 * <p>
 * 用法：{@code java ProducerConsumer [producers] [consumers] [itemsPerProducer] [bufferCapacity]}
 * 默认 2 / 3 / 10 / 5。
 */
public class ProducerConsumer {

    public static void main(String[] args) throws InterruptedException {
        int producerCount = args.length > 0 ? Integer.parseInt(args[0]) : 2;
        int consumerCount = args.length > 1 ? Integer.parseInt(args[1]) : 3;
        int itemsPerProducer = args.length > 2 ? Integer.parseInt(args[2]) : 10;
        int bufferCapacity = args.length > 3 ? Integer.parseInt(args[3]) : 5;

        int totalItems = producerCount * itemsPerProducer;
        Channel<Item> ch = new Channel<>(bufferCapacity);

        AtomicInteger producedCount = new AtomicInteger();
        AtomicInteger consumedCount = new AtomicInteger();
        AtomicInteger sumProduced = new AtomicInteger();
        AtomicInteger sumConsumed = new AtomicInteger();
        // 验证：sumProduced 应等于 sumConsumed；两者都应等于 totalItems*(totalItems-1)/2
        int expectedSum = totalItems * (totalItems - 1) / 2;

        ExecutorService producerPool = Executors.newFixedThreadPool(producerCount);
        ExecutorService consumerPool = Executors.newFixedThreadPool(consumerCount);

        long start = System.nanoTime();

        // 先启动消费者
        for (int c = 0; c < consumerCount; c++) {
            final int consumerId = c;
            consumerPool.submit(() -> {
                try {
                    int localCount = 0;
                    while (true) {
                        Item item = ch.receive();
                        if (item == null) {
                            System.out.printf("[C%d] exit, consumed=%d%n", consumerId, localCount);
                            return;
                        }
                        consumedCount.incrementAndGet();
                        sumConsumed.addAndGet(item.value);
                        localCount++;
                        // 模拟处理耗时，模拟真实工作负载
                        Thread.sleep(20);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        // 再启动生产者
        for (int p = 0; p < producerCount; p++) {
            final int producerId = p;
            producerPool.submit(() -> {
                try {
                    for (int i = 0; i < itemsPerProducer; i++) {
                        int value = producerId * itemsPerProducer + i;
                        ch.send(new Item(producerId, value));
                        producedCount.incrementAndGet();
                        sumProduced.addAndGet(value);
                        // 模拟生产耗时
                        Thread.sleep(15);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        // 等所有生产者完成
        producerPool.shutdown();
        if (!producerPool.awaitTermination(1, TimeUnit.MINUTES)) {
            System.err.println("Producer pool timeout!");
        }

        // 生产结束，关闭 channel
        ch.close();

        // 等所有消费者处理完 buffer 中残留数据后退出
        consumerPool.shutdown();
        if (!consumerPool.awaitTermination(1, TimeUnit.MINUTES)) {
            System.err.println("Consumer pool timeout!");
        }

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        System.out.println();
        System.out.println("=== Result ===");
        System.out.printf("Producers=%d, Consumers=%d, Items/Producer=%d, Buffer=%d%n",
                producerCount, consumerCount, itemsPerProducer, bufferCapacity);
        System.out.printf("Produced:  count=%d  sum=%d%n", producedCount.get(), sumProduced.get());
        System.out.printf("Consumed:  count=%d  sum=%d%n", consumedCount.get(), sumConsumed.get());
        System.out.printf("Expected:  count=%d  sum=%d%n", totalItems, expectedSum);
        System.out.printf("Elapsed:   %d ms%n", elapsedMs);

        boolean countOk = producedCount.get() == totalItems
                && consumedCount.get() == totalItems;
        boolean sumOk = sumProduced.get() == expectedSum
                && sumConsumed.get() == expectedSum
                && sumProduced.get() == sumConsumed.get();

        if (countOk && sumOk) {
            System.out.println("PASS ✓  计数与求和一致");
        } else {
            System.out.println("FAIL ✗  数据不一致（countOk=" + countOk + ", sumOk=" + sumOk + "）");
            System.exit(1);
        }
    }

    private record Item(int producerId, int value) {}
}
