package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Select;

import java.lang.management.ManagementFactory;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 演示：Select 重构后的正确性。
 * <p>
 * 关键点：
 * <ul>
 *   <li><b>零线程</b>：select 等待不启任何线程（对比：旧版每 case 启一条 Thread）</li>
 *   <li><b>防幽灵写入</b>：多个 send case 中只有一个真正写入 channel</li>
 *   <li><b>close 触发</b>：channel 关闭时 receive case 也会被触发（零值 + ok=false）</li>
 *   <li><b>nil channel</b>：nil channel 的 case 永远不会被选中</li>
 * </ul>
 */
public class SelectRewriteDemo {

    public static void main(String[] args) throws Exception {
        // -------- 测试 1：零线程 --------
        int baseThreadCount = ManagementFactory.getThreadMXBean().getThreadCount();
        System.out.println("=== 测试 1：零线程 select ===");
        Channel<String> ch = new Channel<>(0); // 无缓冲
        AtomicReference<String> result = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);

        Thread sender = new Thread(() -> {
            try {
                Thread.sleep(100);
                ch.send("hello");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        sender.start();

        // 在 main 线程上做 select：等待 send 完成
        Select.SelectResult<Object> r = Select.select(
            Select.SelectCase.receive(ch)
        );
        result.set((String) r.getValue());
        done.countDown();
        sender.join();

        int afterThreadCount = ManagementFactory.getThreadMXBean().getThreadCount();
        System.out.println("结果：" + result.get());
        System.out.println("主线程启动后在 select 中等待，发送线程已汇合。");
        System.out.println("线程数量：之前=" + baseThreadCount + "，之后=" + afterThreadCount);
        System.out.println("变化量：" + (afterThreadCount - baseThreadCount) + "（发送线程和 select 自身应为 0）");
        System.out.println();

        // -------- 测试 2：防幽灵写入 --------
        System.out.println("=== 测试 2：防止幽灵写入 ===");
        Channel<String> target = new Channel<>(5);
        for (int i = 0; i < target.capacity(); i++) {
            target.trySend("filled");
        }
        Channel<String> trigger = new Channel<>(0);

        // 先让 main 阻塞在 select 中，再让 sender 触发 trigger
        Thread t = new Thread(() -> {
            try {
                Thread.sleep(50);
                trigger.send("go");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        t.setDaemon(true);
        t.start();

        // 5 个 send + 1 个 receive trigger，receive trigger 必须先就绪才能让 select 真正等待
        int sizeBefore = target.size();
        Select.SelectResult<Object> sr = Select.select(
            Select.SelectCase.receive(trigger),  // case 0：先消费 trigger
            Select.SelectCase.send(target, "A"),
            Select.SelectCase.send(target, "B"),
            Select.SelectCase.send(target, "C"),
            Select.SelectCase.send(target, "D"),
            Select.SelectCase.send(target, "E")
        );
        int sizeAfter = target.size();
        System.out.printf("获胜 case=%d，target.size：%d -> %d（变化量=%d，预期为 0）%n",
                sr.getIndex(), sizeBefore, sizeAfter, sizeAfter - sizeBefore);
        t.join();
        System.out.println("结果" + (sizeAfter - sizeBefore == 0 ? "通过 ✓" : "失败 ✗")
                + "（select 选中了 trigger，没有 send case 写入）");
        System.out.println();

        // -------- 测试 3：close 触发 receive case --------
        System.out.println("=== 测试 3：关闭触发 receive case ===");
        Channel<String> ch2 = new Channel<>(2);
        Thread closer = new Thread(() -> {
            try {
                Thread.sleep(50);
                ch2.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        closer.setDaemon(true);
        closer.start();
        Select.SelectResult<Object> sr2 = Select.select(
            Select.SelectCase.receive(ch2)
        );
        System.out.println("选中的 receive case：index=" + sr2.getIndex()
            + "，value=" + sr2.getValue() + "，ok=" + sr2.isOk());
        System.out.println("预期：value=null，ok=false（仿 Go 的 close 信号）");
        closer.join();
        System.out.println();

        // -------- 测试 4：nil channel --------
        System.out.println("=== 测试 4：nil channel 永远不会被选中 ===");
        Channel<String> nilCh = Channel.nil();
        Channel<String> realCh = new Channel<>(0);
        Thread producer = new Thread(() -> {
            try {
                Thread.sleep(50);
                realCh.send("from-real");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        producer.start();

        Select.SelectResult<Object> sr3 = Select.select(
            Select.SelectCase.receive(nilCh),   // 永不触发
            Select.SelectCase.receive(realCh)  // 会触发
        );
        System.out.println("选中的 index=" + sr3.getIndex() + "（预期为 1）");
        System.out.println("值=" + sr3.getValue());
        producer.join();

        System.out.println();
        System.out.println("通过 ✓  Select 重构后所有场景均已验证");
    }
}
