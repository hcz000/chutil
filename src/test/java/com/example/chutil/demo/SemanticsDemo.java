package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Select;
import com.example.chutil.util.Select.SelectCase;
import com.example.chutil.util.Select.SelectResult;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 演示：近期对齐 Go / 修复的关键语义。
 * <p>
 * 场景：
 * <ul>
 *   <li><b>buffered channel FIFO</b>：receive 先排空 buffer，再与阻塞 sender 握手
 *       （对齐 Go：sender 满时入队，receiver 按 1,2,3 顺序消费，而非 3,1,2）</li>
 *   <li><b>forEach 完成标志</b>：返回 boolean，区分"自然消费到 close"与"谓词提前终止"</li>
 *   <li><b>send on closed channel</b>：已 park 的 sender 在 close 后抛 IllegalStateException</li>
 *   <li><b>trySend / tryReceive 唤醒 select</b>：try 操作直传 waiter 时 select 能感知</li>
 *   <li><b>select 并发竞态</b>：先订阅后注册，注册与订阅窗口内的事件不再丢失，不会挂死</li>
 * </ul>
 */
public class SemanticsDemo {

    static int failures = 0;

    public static void main(String[] args) throws Exception {
        bufferedFifo();
        forEachCompletionFlag();
        sendOnClosed();
        tryOpsWakeSelect();
        selectRaceNoHang();

        System.out.println();
        if (failures == 0) {
            System.out.println("PASS ✓  SemanticsDemo 全部场景通过");
        } else {
            System.out.println("FAIL ✗  " + failures + " 个场景未通过");
            System.exit(1);
        }
    }

    static void check(boolean cond, String msg) {
        if (cond) {
            System.out.println("  OK:   " + msg);
        } else {
            failures++;
            System.out.println("  FAIL: " + msg);
        }
    }

    // -------- 用例 1：buffered channel FIFO（Go 语义）--------
    static void bufferedFifo() throws Exception {
        System.out.println("=== 用例 1: buffered channel FIFO ===");
        Channel<Integer> ch = new Channel<>(2);
        AtomicBoolean producerDone = new AtomicBoolean(false);
        Thread producer = new Thread(() -> {
            try {
                ch.send(1);
                ch.send(2);
                ch.send(3); // buffer 满，park 在 sendWaiters
                ch.send(4);
                ch.send(5);
                ch.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                producerDone.set(true);
            }
        });
        producer.start();
        // 等 producer 把 [1,2] 填进 buffer 并 park 在 send(3)，让"阻塞 sender + 满 buffer"场景成立
        Thread.sleep(100);

        List<Integer> got = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            got.add(ch.receive());
        }
        producer.join(2000);
        check(!producer.isAlive(), "producer 5 个值全部送出并 close");
        System.out.println("  consumed = " + got);
        check(got.equals(List.of(1, 2, 3, 4, 5)),
                "阻塞 sender 存在时仍按 FIFO 消费（而非 sender 优先的 3,1,2…）");
        System.out.println();
    }

    // -------- 用例 2：forEach 完成标志 --------
    static void forEachCompletionFlag() throws Exception {
        System.out.println("=== 用例 2: forEach 完成标志 ===");
        Channel<Integer> ch = new Channel<>(5);
        for (int i = 1; i <= 5; i++) ch.send(i);
        ch.close();

        List<Integer> all = new ArrayList<>();
        boolean completed = ch.forEach(v -> { all.add(v); return true; });
        System.out.println("  自然结束: completed=" + completed + ", consumed=" + all);
        check(completed, "消费到 close 自然结束返回 true");
        check(all.equals(List.of(1, 2, 3, 4, 5)), "全部 5 个值被消费");

        Channel<Integer> ch2 = new Channel<>(5);
        for (int i = 1; i <= 5; i++) ch2.send(i);
        ch2.close();

        List<Integer> early = new ArrayList<>();
        boolean stopped = ch2.forEach(v -> { early.add(v); return v < 3; });
        System.out.println("  提前终止: completed=" + stopped + ", consumed=" + early);
        check(!stopped, "谓词返回 false 提前终止返回 false");
        check(early.equals(List.of(1, 2, 3)),
                "提前终止：消费到谓词返回 false 的值（1,2,3）为止");
        System.out.println();
    }

    // -------- 用例 3：send on closed channel --------
    static void sendOnClosed() throws Exception {
        System.out.println("=== 用例 3: send on closed channel ===");
        Channel<Integer> ch = new Channel<>(1);
        ch.send(1); // 填满 buffer

        AtomicReference<Throwable> parkedErr = new AtomicReference<>();
        CountDownLatch parked = new CountDownLatch(1);
        Thread t = new Thread(() -> {
            try {
                ch.send(2); // buffer 满，park
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IllegalStateException e) {
                parkedErr.set(e);
            } finally {
                parked.countDown();
            }
        });
        t.start();
        Thread.sleep(100); // 让 send(2) 真正 park
        ch.close();        // 唤醒所有 park 的 sender

        parked.await();
        t.join(2000);
        check(!t.isAlive(), "park 的 sender 在 close 后解除阻塞");
        check(parkedErr.get() instanceof IllegalStateException,
                "park 的 sender 抛 IllegalStateException（值未被静默丢弃）");

        // 对已关闭的 channel send，立即抛异常
        try {
            ch.send(3);
            check(false, "close 后 send 应抛异常");
        } catch (IllegalStateException e) {
            check(true, "close 后 send 立即抛 IllegalStateException");
        }
        System.out.println();
    }

    // -------- 用例 4：trySend / tryReceive 唤醒 select --------
    static void tryOpsWakeSelect() throws Exception {
        System.out.println("=== 用例 4: trySend / tryReceive 唤醒 select ===");
        // trySend 交付给 select 预注册的 receive waiter
        Channel<String> ch1 = new Channel<>();
        Thread sender = new Thread(() -> {
            try {
                Thread.sleep(200); // 确保 select 先注册
            } catch (InterruptedException ignored) {}
            ch1.trySend("from-trySend");
        });
        sender.start();
        SelectResult<Object> r1 = Select.select(SelectCase.receive(ch1));
        sender.join();
        System.out.println("  trySend -> select receive case: value=" + r1.getValue()
                + " ok=" + r1.isOk() + " index=" + r1.getIndex());
        check(r1.isOk() && "from-trySend".equals(r1.getValue()),
                "trySend 直传给 select 的 receive case，select 被唤醒");

        // tryReceive 消费 select 预注册的 send waiter
        Channel<String> ch2 = new Channel<>();
        Thread receiver = new Thread(() -> {
            try {
                Thread.sleep(200); // 确保 select 先注册
            } catch (InterruptedException ignored) {}
            ch2.tryReceive();
        });
        receiver.start();
        SelectResult<Object> r2 = Select.select(SelectCase.send(ch2, "to-tryReceive"));
        receiver.join();
        System.out.println("  tryReceive -> select send case: ok=" + r2.isOk()
                + " index=" + r2.getIndex());
        check(r2.isOk(), "tryReceive 消费 select 的 send waiter，select 被唤醒");
        System.out.println();
    }

    // -------- 用例 5：select 并发竞态不挂死 --------
    static void selectRaceNoHang() throws Exception {
        System.out.println("=== 用例 5: select 并发竞态（先订阅后注册，事件不丢失）===");
        int n = 1000;
        for (int i = 0; i < n; i++) {
            Channel<Integer> ch = new Channel<>();
            final int v = i;
            Thread s = new Thread(() -> {
                try {
                    ch.send(v);
                } catch (InterruptedException ignored) {}
            });
            s.start();
            SelectResult<Object> r = Select.select(SelectCase.receive(ch));
            s.join();
            if (!r.isOk() || !Integer.valueOf(v).equals(r.getValue())) {
                check(false, "iteration " + i + " 竞态结果错误: " + r);
                return;
            }
        }
        check(true, n + " 轮并发 send vs select-receive，无一挂死、结果全部正确");
        System.out.println();
    }
}
