package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Channel.ReceiveResult;

/**
 * 演示：区分"收到零值"与"channel 关闭"。
 * <p>
 * 场景：发送 0 / false / "" 等合法零值到 channel，close 后消费；
 * 用 {@code receive()} 看不到差异，用 {@code receiveOrClosed()} 一目了然。
 */
public class CloseVsZeroValue {

    public static void main(String[] args) throws InterruptedException {
        // 发送 Integer 类型，其中 0 是合法零值
        Channel<Integer> ch = new Channel<>(4);
        ch.send(0);
        ch.send(1);
        ch.send(2);
        ch.close(); // 排空 buffer 后下一次 receive 应返回关闭信号

        System.out.println("=== 旧 API (receive() 拿不到差异) ===");
        while (true) {
            Integer v = ch.receive();
            if (v == null) {
                System.out.println("receive() -> null（无法区分'零值'与'关闭'）");
                break;
            }
            System.out.println("receive() -> " + v);
        }

        // 重新构造同样场景
        Channel<Integer> ch2 = new Channel<>(4);
        ch2.send(0);
        ch2.send(1);
        ch2.send(2);
        ch2.close();

        System.out.println();
        System.out.println("=== 新 API (receiveOrClosed() 明确区分) ===");
        while (true) {
            ReceiveResult<Integer> r = ch2.receiveOrClosed();
            if (!r.ok()) {
                System.out.println("receiveOrClosed() -> " + r + "  (确认是关闭)");
                break;
            }
            System.out.println("receiveOrClosed() -> (" + r.value() + ", ok=true)");
        }

        // 非阻塞场景：tryReceiveOrClosed
        Channel<Integer> ch3 = new Channel<>(2);
        System.out.println();
        System.out.println("=== tryReceiveOrClosed 非阻塞场景 ===");
        ReceiveResult<Integer> r1 = ch3.tryReceiveOrClosed();
        System.out.println("空 buffer receive: " + r1 + "  (ok=false)"); // (null, ok=false)
        ch3.send(0);
        ReceiveResult<Integer> r2 = ch3.tryReceiveOrClosed();
        System.out.println("取出 0 之后:       " + r2 + "  (ok=true)");  // (0, ok=true)
        ch3.close();
        ReceiveResult<Integer> r3 = ch3.tryReceiveOrClosed();
        System.out.println("关闭后空 buffer:   " + r3 + "  (ok=false)"); // (null, ok=false)
    }
}
