package com.example.chutil.bench;

import com.example.chutil.util.Channel;
import com.example.chutil.util.Select;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.util.concurrent.TimeUnit;

/**
 * Channel 性能基准测试。
 * <p>
 * 覆盖以下场景：
 * <ul>
 *   <li>无缓冲 channel 直传（Waiter 池化生效路径）</li>
 *   <li>有缓冲 channel 收发（快速路径，无 Waiter 分配）</li>
 *   <li>高并发竞争（锁争用压力）</li>
 *   <li>Select 多路复用（轻量级事件订阅生效路径）</li>
 * </ul>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 3, time = 2)
@Fork(value = 1, jvmArgsAppend = {"-Xms256m", "-Xmx256m"})
@State(Scope.Benchmark)
public class ChannelBenchmark {

    // ============= 参数化 =============

    @Param({"0", "64", "1024"})
    private int capacity;

    // ============= 单生产者-单消费者（无缓冲/有缓冲直传） =============

    /**
     * 单线程对：一个 sender 一个 receiver，通过 channel 传递 Integer。
     * 无缓冲时每次都需要 Waiter 握手（池化生效）；有缓冲时走快速路径。
     */
    @Benchmark
    @Group("spsc")
    @GroupThreads(1)
    public void spscSender() throws InterruptedException {
        spscChannel.send(MESSAGE);
    }

    @Benchmark
    @Group("spsc")
    @GroupThreads(1)
    public void spscReceiver() throws InterruptedException {
        spscChannel.receive();
    }

    @Setup(Level.Invocation)
    public void setupSpsc() {
        spscChannel = new Channel<>(capacity);
    }

    private Channel<Integer> spscChannel;

    // ============= 多生产者-单消费者（锁竞争） =============

    /**
     * 4 个 sender 竞争同一个 channel，1 个 receiver 消费。
     * 测试 ReentrantLock 在高竞争下的表现。
     */
    @Benchmark
    @Group("mpsc")
    @GroupThreads(4)
    public void mpscSender() throws InterruptedException {
        mpscChannel.send(MESSAGE);
    }

    @Benchmark
    @Group("mpsc")
    @GroupThreads(1)
    public void mpscReceiver() throws InterruptedException {
        mpscChannel.receive();
    }

    @Setup(Level.Invocation)
    public void setupMpsc() {
        mpscChannel = new Channel<>(capacity);
    }

    private Channel<Integer> mpscChannel;

    // ============= 缓冲 channel 纯吞吐（无 Waiter，纯快速路径） =============

    /**
     * 单线程向缓冲 channel 写入 N 个元素后立即读出。
     * 不触发 Waiter 路径，纯粹测试锁 + buffer 操作的开销。
     * 仅在 capacity > 0 时有意义。
     */
    @Benchmark
    @OperationsPerInvocation(BATCH_SIZE)
    public int bufferedRoundTrip() throws InterruptedException {
        if (capacity <= 0) {
            // 无缓冲时退化为单次 send+receive
            Channel<Integer> ch = new Channel<>();
            ch.send(MESSAGE);
            return ch.receive();
        }
        Channel<Integer> ch = new Channel<>(capacity);
        int count = Math.min(BATCH_SIZE, capacity);
        for (int i = 0; i < count; i++) {
            ch.send(i);
        }
        int last = 0;
        for (int i = 0; i < count; i++) {
            last = ch.receive();
        }
        return last;
    }

    // ============= Select 多路复用 =============

    /**
     * Select 两路 receive：一路有数据立即可读，另一路空 channel。
     * 测试事件订阅（轻量级 volatile 数组）的开销。
     */
    @Benchmark
    public Object selectTwoChannels() throws InterruptedException {
        return Select.select(
                Select.SelectCase.receive(selectReadyChannel),
                Select.SelectCase.receive(selectEmptyChannel)
        ).getValue();
    }

    @Setup(Level.Invocation)
    public void setupSelect() {
        selectReadyChannel = new Channel<>(1);
        selectReadyChannel.trySend(MESSAGE);
        selectEmptyChannel = new Channel<>(1);
    }

    private Channel<Integer> selectReadyChannel;
    private Channel<Integer> selectEmptyChannel;

    // ============= trySend / tryReceive 纯非阻塞 =============

    /**
     * 纯非阻塞操作吞吐：trySend 到缓冲 channel + tryReceive。
     * 不涉及任何 Waiter / 阻塞路径。
     */
    @Benchmark
    @OperationsPerInvocation(BATCH_SIZE)
    public int nonBlockingThroughput() {
        if (capacity <= 0) return 0;
        Channel<Integer> ch = new Channel<>(capacity);
        int count = Math.min(BATCH_SIZE, capacity);
        for (int i = 0; i < count; i++) {
            ch.trySend(i);
        }
        int last = 0;
        for (int i = 0; i < count; i++) {
            Integer v = ch.tryReceive();
            if (v != null) last = v;
        }
        return last;
    }

    // ============= 常量 =============

    private static final Integer MESSAGE = 42;
    private static final int BATCH_SIZE = 1000;

    // ============= 入口 =============

    public static void main(String[] args) throws Exception {
        Options opt = new OptionsBuilder()
                .include(ChannelBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
