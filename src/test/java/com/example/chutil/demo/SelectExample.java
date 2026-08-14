package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Select;

/**
 * 演示：Select 多路复用 — 同时等待多个 channel，哪个先就绪就选哪个。
 * <p>
 * 场景：
 * <ul>
 *   <li>两个生产者分别在 1 秒和 0.5 秒后向各自 channel 发送数据</li>
 *   <li>Select 同时监听两个 channel + default case</li>
 *   <li>由于 default case 存在，若两个 channel 都未就绪则立即走 default</li>
 * </ul>
 */
public class SelectExample {
    public static void main(String[] args) throws InterruptedException {
        // 用 buffered channel 避免生产者阻塞导致 JVM 无法退出
        Channel<Integer> ch1 = new Channel<>(1);
        Channel<String> ch2 = new Channel<>(2);

        // 生产者 1：1 秒后发送整数 42 并关闭 channel
        new Thread(() -> {
            try {
                Thread.sleep(1000);
                ch1.send(42);
                ch1.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        // 生产者 2：0.5 秒后发送字符串 "Hello" 并关闭 channel
        new Thread(() -> {
            try {
                Thread.sleep(500);
                ch2.send("Hello");
                ch2.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();

        // Select 同时等待 ch1（Integer）和 ch2（String），附带 default 分支
        // 本例中 ch2 先就绪（0.5s < 1s），但因 default 存在，select 可能立即返回 default
        Select.SelectResult<?> result = Select.select(
            Select.SelectCase.receive(ch1),
            Select.SelectCase.receive(ch2),
            Select.SelectCase.defaultCase()
        );
        // 输出选中结果：index 对应 case 编号（0=ch1, 1=ch2, 2=default）
        System.out.println("选中的 case：" + result.getIndex());
        System.out.println("值：" + result.getValue());
        System.out.println("是否成功：" + result.isOk());
    }
}
