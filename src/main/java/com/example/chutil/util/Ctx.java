package com.example.chutil.util;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class Ctx implements Context {
    private final Context parent;
    private final AtomicBoolean cancelled = new AtomicBoolean(false);
    private final AtomicReference<Throwable> cancelCause = new AtomicReference<>();
    private final long deadline;
    private final boolean hasDeadline;
    private final List<Runnable> listeners = new CopyOnWriteArrayList<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition cancelCondition = lock.newCondition();

    // Done channel（仿 Go 的 ctx.Done() <-chan struct{}）
    // 取消时 close，select case <-ctx.Done() 即可感知取消
    private final Channel<Void> done = new Channel<>(0);

    // 定时任务调度器
    private ScheduledFuture<?> timeoutFuture;
    private final ScheduledExecutorService scheduler;

    // 静态调度器
    private static final ScheduledExecutorService DEFAULT_SCHEDULER =
        Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "context-scheduler");
            t.setDaemon(true);
            return t;
        });

    // 根上下文
    public static final Ctx BACKGROUND = new Ctx(null, 0, false);

    private Ctx(Context parent, long deadline, boolean hasDeadline) {
        this.parent = parent;
        this.deadline = deadline;
        this.hasDeadline = hasDeadline;
        this.scheduler = DEFAULT_SCHEDULER;

        // 监听父上下文取消事件
        if (parent != null) {
            parent.addListener(() -> {
                if (parent.isCancelled()) {
                    cancel(parent.getCancellationCause());
                }
            });
        }
    }

    private void scheduleDeadline(long deadline, Throwable cause) {
        long now = System.currentTimeMillis();
        long delay = deadline <= now ? 0 : deadline - now;
        timeoutFuture = scheduler.schedule(() -> cancel(cause), delay, TimeUnit.MILLISECONDS);
    }

    // ============= Go 风格 API =============

    /**
     * 返回 Done channel（仿 Go 的 ctx.Done() <-chan struct{}）。
     * <p>
     * 当 context 被取消（cancel/timeout/deadline/父 context 取消）时，此 channel 会被 close。
     * 通过 {@code select case <-ctx.Done()} 可以与其他 channel 一起多路复用。
     * <p>
     * 此方法是幂等的：多次调用返回的是同一个 channel。
     */
    public Channel<Void> done() {
        return done;
    }

    /**
     * 返回截止时间的绝对时间戳（毫秒），仿 Go 的 ctx.Deadline() (time.Time, bool)。
     * <p>
     * 如果 context 没有设置 deadline，返回 {@code (0, false)}。
     */
    public Deadline deadline() {
        return hasDeadline ? new Deadline(deadline, true) : new Deadline(0, false);
    }

    /**
     * 返回截止时间。
     */
    public static final class Deadline {
        private final long timeMs;
        private final boolean hasDeadline;

        Deadline(long timeMs, boolean hasDeadline) {
            this.timeMs = timeMs;
            this.hasDeadline = hasDeadline;
        }

        public long timeMs() { return timeMs; }
        public boolean hasDeadline() { return hasDeadline; }

        @Override
        public String toString() {
            return hasDeadline ? "Deadline(" + timeMs + ")" : "no-deadline";
        }
    }

    // 创建可取消的子上下文
    public static Ctx withCancel(Context parent) {
        return new Ctx(requireParent(parent), 0, false);
    }

    // 创建带超时的子上下文
    public static Ctx withTimeout(Context parent, Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        long now = System.currentTimeMillis();
        long requestedDeadline = saturatingAdd(now, timeout.toMillis());
        long deadline = effectiveDeadline(requireParent(parent), requestedDeadline);
        Ctx ctx = new Ctx(parent, deadline, true);
        ctx.scheduleDeadline(deadline,
                new DeadlineExceededException("Context timeout after " + timeout));
        return ctx;
    }

    // 创建带截止时间的子上下文
    public static Ctx withDeadline(Context parent, long deadline) {
        Context checkedParent = requireParent(parent);
        long now = System.currentTimeMillis();
        long effectiveDeadline = effectiveDeadline(checkedParent, deadline);
        Ctx ctx = new Ctx(checkedParent, effectiveDeadline, true);
        if (effectiveDeadline <= now) {
            ctx.cancel(new DeadlineExceededException("Context deadline exceeded"));
        } else {
            ctx.scheduleDeadline(effectiveDeadline,
                    new DeadlineExceededException("Context deadline exceeded"));
        }
        return ctx;
    }

    private static Context requireParent(Context parent) {
        return Objects.requireNonNull(parent, "parent");
    }

    private static long effectiveDeadline(Context parent, long requestedDeadline) {
        if (parent instanceof Ctx ctx && ctx.hasDeadline) {
            return Math.min(ctx.deadline, requestedDeadline);
        }
        return requestedDeadline;
    }

    private static long saturatingAdd(long left, long right) {
        if (right > 0 && left > Long.MAX_VALUE - right) return Long.MAX_VALUE;
        if (right < 0 && left < Long.MIN_VALUE - right) return Long.MIN_VALUE;
        return left + right;
    }

    // ============= WithValue =============

    private final java.util.Map<Object, Object> values = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * 创建带 value 的子 context（仿 Go 的 context.WithValue）。
     * <p>
     * 用于在 API 调用链中传递请求范围内的元数据（如 userId、traceId 等）。
     * <p>
     * key 建议使用自定义类型以避免冲突。
     */
    public Ctx withValue(Object key, Object value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        Ctx child = new Ctx(this, this.deadline, this.hasDeadline);
        // 继承父 context 的所有 value
        child.values.putAll(this.values);
        child.values.put(key, value);
        return child;
    }

    /**
     * 获取 value（仿 Go 的 ctx.Value(key)）。
     *
     * @return value，如果不存在返回 null
     */
    public Object value(Object key) {
        Objects.requireNonNull(key, "key");
        // 优先用 key 自身的 equals/hashCode 查；查不到再用 Class key 查
        Object v = values.get(key);
        if (v != null) return v;
        // 兼容"类型 key"：如果 key 是 Class，用 Class 作为 key 查
        if (key instanceof Class<?> cls) {
            return values.get(cls);
        }
        return null;
    }

    /**
     * 类型安全的 value 读取。
     */
    @SuppressWarnings("unchecked")
    public <V> V valueAs(Object key, Class<V> type) {
        Object v = value(key);
        if (v == null) return null;
        if (type.isInstance(v)) {
            return (V) v;
        }
        throw new ClassCastException("key " + key + " 对应的值不是类型 " + type);
    }

    // ============= 类型 key 的便捷重载 =============

    /**
     * 按 Class 类型存 value（仿 Go 习惯：key 是类型本身）。
     */
    public <V> Ctx withValue(Class<V> type, V value) {
        return withValue((Object) type, value);
    }

    /**
     * 按 Class 类型取 value。
     */
    @SuppressWarnings("unchecked")
    public <V> V value(Class<V> type) {
        Object v = values.get(type);
        return v == null ? null : (V) v;
    }

    @Override
    public boolean isCancelled() {
        return cancelled.get();
    }

    @Override
    public Throwable getCancellationCause() {
        return cancelCause.get();
    }

    @Override
    public boolean isTimeout() {
        if (!hasDeadline) return false;
        return System.currentTimeMillis() > deadline;
    }

    @Override
    public void addListener(Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        boolean runNow;
        lock.lock();
        try {
            runNow = cancelled.get();
            if (!runNow) {
                listeners.add(listener);
            }
        } finally {
            lock.unlock();
        }
        if (runNow) {
            listener.run();
        }
    }

    // 取消上下文
    public void cancel(Throwable cause) {
        List<Runnable> listenersToNotify;
        lock.lock();
        try {
            if (cancelled.get()) {
                return;
            }
            // 默认使用 CanceledException（仿 Go 的 context.Canceled）
            if (cause == null) {
                cause = new CanceledException();
            }
            cancelCause.set(cause);
            cancelled.set(true);

            // 取消超时任务
            if (timeoutFuture != null) {
                timeoutFuture.cancel(false);
            }

            listenersToNotify = new ArrayList<>(listeners);
            listeners.clear();
            cancelCondition.signalAll();
        } finally {
            lock.unlock();
        }

        // 关闭 done channel（仿 Go 的 close(ctx.Done())）
        done.close();

        // 通知所有监听器
        for (Runnable listener : listenersToNotify) {
            try {
                listener.run();
            } catch (Exception ignored) {}
        }
    }

    /**
     * 无参 cancel，使用默认的 CanceledException。
     */
    public void cancel() {
        cancel(null);
    }

    // 等待取消
    public void awaitCancellation() throws InterruptedException {
        if (isCancelled()) return;

        lock.lock();
        try {
            while (!isCancelled()) {
                cancelCondition.await();
            }
        } finally {
            lock.unlock();
        }
    }
}
