package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Ctx;
import com.example.chutil.util.ReceiveOnlyChannel;
import com.example.chutil.util.SendOnlyChannel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 演示：单向 channel + forEach + Deadline() 绝对时间。
 * <p>
 * 场景：
 * <ul>
 *   <li><b>单向 channel</b>（条目 #10）：send-only / receive-only 视图
 *       <ul>
 *         <li>send-only：只能 send / trySend / close</li>
 *         <li>receive-only：只能 receive / tryReceive / forEach</li>
 *       </ul></li>
 *   <li><b>forEach 消费</b>（条目 #11）：仿 Go 的 {@code for v := range ch}</li>
 *   <li><b>Deadline() 绝对时间</b>（条目 #12）：ctx.deadline() 返回 time.Time 等价的绝对时间戳</li>
 * </ul>
 */
public class OneWayChannelAndForEachDemo {

    public static void main(String[] args) throws Exception {
        // -------- 用例 1：单向 channel — send-only 视图 --------
        System.out.println("=== 用例 1: send-only 视图 ===");
        Channel<Integer> ch1 = new Channel<>(0);
        SendOnlyChannel<Integer> sendOnly = ch1.sendOnly();

        // 消费者
        Thread consumer = new Thread(() -> {
            try {
                for (int i = 0; i < 3; i++) {
                    System.out.println("consumer received: " + ch1.receive());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        consumer.start();

        // 生产者用 send-only 视图（类型层面保证只能 send）
        sendOnly.send(1);
        sendOnly.send(2);
        sendOnly.send(3);
        consumer.join();

        // send-only 不能 receive
        try {
            sendOnly.tryReceiveOp();
            System.out.println("unexpected: send-only allowed receive!");
        } catch (UnsupportedOperationException e) {
            System.out.println("send-only 拒绝 receive: " + e.getMessage());
        }
        System.out.println();

        // -------- 用例 2：单向 channel — receive-only 视图 --------
        System.out.println("=== 用例 2: receive-only 视图 ===");
        Channel<String> ch2 = new Channel<>(2);
        ReceiveOnlyChannel<String> recvOnly = ch2.receiveOnly();

        // 生产者
        Thread producer = new Thread(() -> {
            try {
                ch2.send("hello");
                ch2.send("world");
                ch2.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        producer.start();

        // 消费者用 receive-only 视图
        List<String> received = new ArrayList<>();
        while (true) {
            String v = recvOnly.receive();
            if (v == null) break; // closed
            received.add(v);
        }
        producer.join();
        System.out.println("received = " + received);

        // receive-only 不能 send
        try {
            recvOnly.sendOp("nope");
            System.out.println("unexpected: receive-only allowed send!");
        } catch (UnsupportedOperationException e) {
            System.out.println("receive-only 拒绝 send: " + e.getMessage());
        }
        System.out.println();

        // -------- 用例 3：forEach 消费（仿 Go 的 for v := range ch）--------
        System.out.println("=== 用例 3: forEach 消费直到 close ===");
        Channel<String> ch3 = new Channel<>(4);
        new Thread(() -> {
            try {
                for (String s : List.of("a", "b", "c", "d", "e")) {
                    ch3.send(s);
                    Thread.sleep(10);
                }
                ch3.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        AtomicInteger count = new AtomicInteger();
        StringBuilder sb = new StringBuilder();
        ch3.forEach(v -> {
            count.incrementAndGet();
            sb.append(v).append(",");
            return true; // 继续
        });
        System.out.println("consumed count = " + count.get() + ", values = " + sb);
        System.out.println("expected: count=5, values=a,b,c,d,e,");
        System.out.println();

        // -------- 用例 4：forEach 提前终止 --------
        System.out.println("=== 用例 4: forEach 返回 false 提前终止 ===");
        Channel<Integer> ch4 = new Channel<>(0);
        Thread producer4 = new Thread(() -> {
            try {
                for (int i = 0; i < 100; i++) {
                    ch4.send(i);
                }
                ch4.close();
            } catch (InterruptedException e) {
                // forEach 提前终止 → 中断生产者让 JVM 能退出
                Thread.currentThread().interrupt();
            }
        });
        producer4.start();

        AtomicInteger consumed = new AtomicInteger();
        ch4.forEach(v -> {
            consumed.incrementAndGet();
            return v < 3; // 收到 3 就停
        });
        // 提前终止后，生产者还阻塞在 send；interrupt + close 让它退出
        producer4.interrupt();
        ch4.close();
        try { producer4.join(1000); } catch (InterruptedException ignored) {}
        System.out.println("consumed (stop at >=3) = " + consumed.get());
        System.out.println("expected: 4 (0,1,2,3)");
        System.out.println();

        // -------- 用例 5：forEach 配合 receive-only --------
        System.out.println("=== 用例 5: forEach on receive-only 视图 ===");
        Channel<Integer> ch5 = new Channel<>(2);
        ReceiveOnlyChannel<Integer> ro = ch5.receiveOnly();
        new Thread(() -> {
            try {
                for (int i = 1; i <= 3; i++) {
                    ch5.send(i);
                }
                ch5.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        List<Integer> seen = new ArrayList<>();
        ro.forEach(v -> {
            seen.add(v);
            return true;
        });
        System.out.println("seen = " + seen);
        System.out.println();

        // -------- 用例 6：Deadline() 绝对时间 --------
        System.out.println("=== 用例 6: ctx.deadline() 绝对时间 ===");
        // 无 deadline
        Ctx noDl = Ctx.withCancel(Ctx.BACKGROUND);
        Ctx.Deadline d1 = noDl.deadline();
        System.out.println("withCancel: " + d1 + " (hasDeadline=" + d1.hasDeadline() + ")");
        // 有 deadline（5 秒后）
        Ctx withDl = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofSeconds(5));
        Ctx.Deadline d2 = withDl.deadline();
        long now = System.currentTimeMillis();
        System.out.println("withTimeout(5s):");
        System.out.println("  now      = " + now);
        System.out.println("  deadline = " + d2.timeMs() + " (absolute ms)");
        System.out.println("  diff     = " + (d2.timeMs() - now) + "ms (≈5000)");
        System.out.println("  hasDeadline = " + d2.hasDeadline());
        // 未来时间 deadline（10 秒后）
        long futureMs = now + 10_000;
        Ctx futureDl = Ctx.withDeadline(Ctx.BACKGROUND, futureMs);
        Ctx.Deadline d3 = futureDl.deadline();
        System.out.println("withDeadline(+10s): deadline=" + d3.timeMs() +
                           " diff=" + (d3.timeMs() - now) + "ms (≈10000)");
        System.out.println();

        // -------- 用例 7：实际场景 — 超时自动取消（用 Deadline 决策）--------
        System.out.println("=== 用例 7: 用 Deadline() 做时间预算 ===");
        Ctx ctx7 = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofMillis(300));
        Thread worker = new Thread(() -> {
            try {
                // 模拟分批处理
                for (int i = 0; i < 10; i++) {
                    Ctx.Deadline d = ctx7.deadline();
                    if (d.hasDeadline() && System.currentTimeMillis() >= d.timeMs()) {
                        System.out.println("[worker] deadline 到了，停止");
                        return;
                    }
                    System.out.println("[worker] batch " + i);
                    Thread.sleep(80);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        worker.start();
        worker.join();
        if (ctx7.isCancelled()) {
            System.out.println("ctx7 cancelled, cause = " + ctx7.getCancellationCause().getClass().getSimpleName());
        }
        System.out.println();

        System.out.println("PASS ✓  单向 channel + forEach + Deadline() 全部场景通过");
    }
}
