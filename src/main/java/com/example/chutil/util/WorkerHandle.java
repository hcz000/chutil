package com.example.chutil.util;

import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link Workers} 启动的 worker 生命周期句柄。
 */
public final class WorkerHandle implements AutoCloseable {
    private final Ctx context;
    private final ExecutorService executor;
    private final Channel<?> output;
    private final AtomicInteger remaining;
    private final CountDownLatch done = new CountDownLatch(1);
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean cancelled = new AtomicBoolean();

    WorkerHandle(Ctx context, ExecutorService executor, int workers, Channel<?> output) {
        this.context = Objects.requireNonNull(context, "context");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.output = Objects.requireNonNull(output, "output");
        this.remaining = new AtomicInteger(workers);
    }

    /** 取消所有 worker，并中断当前正在运行的任务。 */
    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            context.cancel();
        }
        executor.shutdownNow();
    }

    /** 等待所有 worker 停止。 */
    public void await() throws InterruptedException {
        done.await();
    }

    /** 等待所有 worker 停止，或等待时间超时。 */
    public boolean await(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit");
        return done.await(timeout, unit);
    }

    /** 返回第一个 worker 异常；没有异常时返回 {@code null}。 */
    public Throwable failure() {
        return failure.get();
    }

    /** 返回所有 worker 是否已经停止。 */
    public boolean isDone() {
        return done.getCount() == 0;
    }

    /** 返回所有 worker 共享的子 context。 */
    public Ctx context() {
        return context;
    }

    /** 等待完成，并重新抛出第一个 worker 异常。 */
    public void awaitOrThrow() throws Exception {
        await();
        Throwable problem = failure();
        if (problem == null) {
            return;
        }
        if (problem instanceof Exception exception) {
            throw exception;
        }
        if (problem instanceof Error error) {
            throw error;
        }
        throw new RuntimeException(problem);
    }

    void fail(Throwable problem) {
        if (problem == null || context.isCancelled()) {
            return;
        }
        if (failure.compareAndSet(null, problem)) {
            context.cancel(problem);
            executor.shutdownNow();
        }
    }

    void workerFinished() {
        if (remaining.decrementAndGet() == 0) {
            if (!output.isNil()) {
                output.close();
            }
            executor.shutdown();
            done.countDown();
        }
    }

    @Override
    public void close() {
        cancel();
    }
}
