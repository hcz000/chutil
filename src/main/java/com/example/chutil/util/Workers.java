package com.example.chutil.util;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/** 为生成的 channel worker 适配器提供运行时支持。 */
public final class Workers {
    private Workers() {}

    @FunctionalInterface
    public interface Task<I, O> {
        O apply(Ctx context, I value) throws Exception;
    }

    /**
     * 启动固定数量的 worker，把 {@code input} 中的值转换后发送到
     * {@code output}。关闭输入 channel 或取消父 context 会停止 worker。
     */
    public static <I, O> WorkerHandle start(
            Ctx parent,
            Channel<I> input,
            Channel<O> output,
            int parallelism,
            Task<I, O> task) {
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(task, "task");
        if (parallelism <= 0) {
            throw new IllegalArgumentException("worker 数量必须大于 0");
        }

        Ctx context = Ctx.withCancel(parent);
        AtomicInteger threadIds = new AtomicInteger();
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable,
                    "chutil-worker-" + threadIds.incrementAndGet());
            thread.setDaemon(false);
            return thread;
        };
        ExecutorService executor = Executors.newFixedThreadPool(parallelism, threadFactory);
        WorkerHandle handle = new WorkerHandle(context, executor, parallelism, output);

        for (int i = 0; i < parallelism; i++) {
            executor.execute(() -> runWorker(handle, context, input, output, task));
        }
        return handle;
    }

    private static <I, O> void runWorker(
            WorkerHandle handle,
            Ctx context,
            Channel<I> input,
            Channel<O> output,
            Task<I, O> task) {
        try {
            while (!context.isCancelled()) {
                Select.SelectResult<Object> received =
                        ContextualSelect.selectWithContext(
                                context,
                                Select.SelectCase.receive(input));
                if (received.getIndex() != 0 || !received.isOk()) {
                    return;
                }

                @SuppressWarnings("unchecked")
                I value = (I) received.getValue();
                O result = Objects.requireNonNull(
                        task.apply(context, value),
                        "channel worker task returned null");

                Select.SelectResult<Object> sent =
                        ContextualSelect.selectWithContext(
                                context,
                                Select.SelectCase.send(output, result));
                if (sent.getIndex() != 0 || !sent.isOk()) {
                    return;
                }
            }
        } catch (InterruptedException interrupted) {
            if (!context.isCancelled()) {
                handle.fail(interrupted);
            }
            Thread.currentThread().interrupt();
        } catch (Throwable problem) {
            handle.fail(problem);
        } finally {
            handle.workerFinished();
        }
    }
}
