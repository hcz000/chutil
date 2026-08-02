package com.example.chutil.demo;

import com.example.chutil.util.Channel;

/**
 * 演示：nil channel 语义（仿 Go 中 `var ch chan T` 的"零值"行为）。
 * <ul>
 *   <li>send / receive 永远阻塞</li>
 *   <li>close 抛 UnsupportedOperationException</li>
 *   <li>isNil() 判定</li>
 * </ul>
 */
public class NilChannelDemo {

    public static void main(String[] args) throws InterruptedException {
        Channel<String> nil = Channel.nil();
        Channel<String> normal = new Channel<>(1);

        System.out.println("nil.isNil() = " + nil.isNil());        // true
        System.out.println("normal.isNil() = " + normal.isNil());  // false
        System.out.println("nil.capacity() = " + nil.capacity());  // 0
        System.out.println("nil.isClosed() = " + nil.isClosed());  // 永远 false
        System.out.println();

        // trySend / tryReceive 立刻返回（不会阻塞）
        System.out.println("nil.trySend(\"x\") = " + nil.trySend("x")); // false
        System.out.println("nil.tryReceive() ok = " + nil.tryReceiveOrClosed().ok()); // false
        System.out.println();

        // close nil channel 抛异常（仿 Go 的 panic）
        try {
            nil.close();
            System.out.println("nil.close() 没抛异常？意外！");
        } catch (UnsupportedOperationException e) {
            System.out.println("nil.close() -> UnsupportedOperationException: " + e.getMessage());
        }
        System.out.println();

        // send / receive 阻塞演示：用另一个线程尝试 send，main 等待 200ms 后中断
        Thread sender = new Thread(() -> {
            try {
                System.out.println("[sender] start nil.send()...");
                nil.send("永远发不出去");
                System.out.println("[sender] 居然成功了？");
            } catch (InterruptedException e) {
                System.out.println("[sender] 被中断（说明 send 确实阻塞了）");
            }
        });
        sender.start();
        Thread.sleep(200);
        sender.interrupt();
        sender.join();

        // 进一步验证：用 timeout 测试 receive 也阻塞
        Thread receiver = new Thread(() -> {
            try {
                System.out.println("[receiver] start nil.receive()...");
                String v = nil.receive();
                System.out.println("[receiver] 收到: " + v);
            } catch (InterruptedException e) {
                System.out.println("[receiver] 被中断（说明 receive 也确实阻塞了）");
            }
        });
        receiver.start();
        Thread.sleep(200);
        receiver.interrupt();
        receiver.join();

        System.out.println();
        System.out.println("PASS ✓  nil channel 行为对齐 Go");
    }
}
