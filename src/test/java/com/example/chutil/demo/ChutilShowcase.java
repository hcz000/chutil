package com.example.chutil.demo;

import com.example.chutil.util.Channel;
import com.example.chutil.util.ContextualSelect;
import com.example.chutil.util.Ctx;
import com.example.chutil.util.ReceiveOnlyChannel;
import com.example.chutil.util.Select;
import com.example.chutil.util.SendOnlyChannel;
import com.example.chutil.util.WorkerHandle;
import com.example.chutil.util.ChannelWorker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * chutil 集中式演示入口。
 *
 * <p>不传参数时运行全部场景；也可以传入场景名称单独运行。</p>
 */
public class ChutilShowcase {

    public static void main(String[] args) throws Exception {
        ChutilShowcase showcase = new ChutilShowcase();
        String scene = args.length == 0
                ? "all"
                : args[0].toLowerCase(Locale.ROOT);

        switch (scene) {
            case "all" -> showcase.runAll();
            case "channel" -> channelScene();
            case "select" -> selectScene();
            case "context" -> contextScene();
            case "direction" -> directionScene();
            case "worker" -> showcase.workerScene();
            case "nil" -> nilScene();
            default -> printUsage();
        }
    }

    private void runAll() throws Exception {
        channelScene();
        selectScene();
        contextScene();
        directionScene();
        workerScene();
        nilScene();
        System.out.println("\n全部演示场景运行完成。\n");
    }

    private static void channelScene() throws Exception {
        printTitle("场景 1：基础 Channel、缓冲和关闭");
    
        // --- 无缓冲 channel：发送方阻塞，直到接收方取走 ---
        Channel<String> direct = new Channel<>();
        Thread sender = new Thread(() -> {
            try {
                direct.send("无缓冲 channel 的直传消息");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "演示-发送线程");
        sender.start();
        System.out.println("收到：" + direct.receive());
        sender.join();

        // --- 有缓冲 channel：发送方可直接写入缓冲区，无需等待接收方 ---
        Channel<Integer> buffered = new Channel<>(2);
        buffered.send(10);
        buffered.send(20);
        buffered.close(); // 关闭后仍可读取缓冲区中的残留数据
        System.out.println("关闭后先读取缓冲区：" + buffered.receiveOrClosed());
        System.out.println("关闭后再次读取：" + buffered.receiveOrClosed());
        System.out.println("缓冲区排空后的关闭结果：" + buffered.receiveOrClosed()); // ok=false 表示已关闭
    }

    private static void selectScene() throws Exception {
        printTitle("场景 2：select 多路等待和 default");

        // 准备两个 channel：textChannel 无数据，numberChannel 已有一个值
        Channel<String> textChannel = new Channel<>();
        Channel<Integer> numberChannel = new Channel<>(1);
        numberChannel.send(42);

        // select 同时监听多个 case，numberChannel 已就绪会被选中
        // default case 作为兜底：当没有 channel 就绪时走 default
        Select.SelectResult<Object> ready = Select.select(
                Select.SelectCase.receive(textChannel),
                Select.SelectCase.receive(numberChannel),
                Select.SelectCase.defaultCase());
        System.out.println("选中的 case：" + ready.getIndex());
        System.out.println("收到的值：" + ready.getValue());
        System.out.println("是否成功：" + ready.isOk());

        // 第二个 select：两个 channel 都无数据，default case 兜底
        Channel<String> empty = new Channel<>();
        Select.SelectResult<Object> fallback = Select.select(
                Select.SelectCase.receive(empty),
                Select.SelectCase.defaultCase());
        System.out.println("没有 channel 就绪时的 default case：" + fallback.getIndex());
    }

    private static void contextScene() throws Exception {
        printTitle("场景 3：context 超时取消 select");

        // 创建 120ms 超时的 context
        Ctx context = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofMillis(120));
        Channel<String> neverReady = new Channel<>(); // 永远不会有数据的 channel
        long start = System.nanoTime();
        // select 兼听 channel 和 ctx.Done()，ctx 超时后自动返回
        Select.SelectResult<Object> result = ContextualSelect.selectWithContext(
                context,
                Select.SelectCase.receive(neverReady));
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;

        System.out.println("context case 的 index：" + result.getIndex());
        System.out.println("等待耗时：" + elapsedMs + " 毫秒");
        System.out.println("取消原因：" + context.getCancellationCause());
    }

    private static void directionScene() throws Exception {
        printTitle("场景 4：单向 channel 视图");

        // 从双向 channel 获取单向视图：send-only 和 receive-only
        Channel<String> channel = new Channel<>(3);
        SendOnlyChannel<String> output = channel.sendOnly();   // 只能发送
        ReceiveOnlyChannel<String> input = channel.receiveOnly(); // 只能接收

        output.send("第一条");
        output.send("第二条");
        output.close();

        List<String> values = new ArrayList<>();
        input.forEach(value -> {
            values.add(value);
            return true;
        });
        System.out.println("只接收视图读取到：" + values);
        System.out.println("channel 是否关闭：" + input.isClosed());
    }

    private void workerScene() throws Exception {
        printTitle("场景 5：@ChannelWorker 注解 worker");

        // 通过注解处理器自动生成 ChutilShowcaseWorkers 类
        // 注解声明：2 个 worker 并发处理，输入/输出分别绑定到指定 channel
        Channel<WorkerJob> input = new Channel<>(4);
        Channel<WorkerResult> output = new Channel<>(4);
        WorkerHandle handle = ChutilShowcaseWorkers.startProcess(
                this,
                Ctx.BACKGROUND,
                input,
                output);

        for (int i = 1; i <= 4; i++) {
            input.send(new WorkerJob(i));
        }
        input.close();

        List<Integer> results = new ArrayList<>();
        output.forEach(result -> {
            results.add(result.value());
            return true;
        });
        handle.awaitOrThrow();
        Collections.sort(results);
        System.out.println("worker 处理结果：" + results);
        System.out.println("所有 worker 已结束，输出 channel 已关闭。");
    }

    @ChannelWorker(input = "任务输入", output = "任务输出", workers = 2)
    WorkerResult process(Ctx context, WorkerJob job) {
        return new WorkerResult(job.value() * 10);
    }

    private static void nilScene() throws Exception {
        printTitle("场景 6：nil channel");

        // nil channel 仿 Go 的零值 channel：send/receive 永远阻塞，不会被 select 选中
        Channel<String> nil = Channel.nil();
        Channel<String> ready = new Channel<>(1);
        ready.send("真实 channel");

        Select.SelectResult<Object> result = Select.select(
                Select.SelectCase.receive(nil),
                Select.SelectCase.receive(ready));
        System.out.println("nil channel 是否选中：" + (result.getIndex() == 0));
        System.out.println("实际选中的 index：" + result.getIndex());
        System.out.println("nil.trySend：" + nil.trySend("不会发送"));
        System.out.println("nil.tryReceive 是否成功：" + nil.tryReceiveOrClosed().ok());
    }

    private static void printTitle(String title) {
        System.out.println("\n=== " + title + " ===");
    }

    private static void printUsage() {
        System.out.println("用法：ChutilShowcase [all|channel|select|context|direction|worker|nil]");
    }

    record WorkerJob(int value) {}

    record WorkerResult(int value) {}
}
