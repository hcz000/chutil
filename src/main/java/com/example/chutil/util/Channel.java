package com.example.chutil.util;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Go 风格的并发通道。
 * <p>
 * 语义对齐 Go channel：
 * <ul>
 *   <li>无缓冲 (capacity=0)：send 与 receive 必须同时就绪才能完成传递（直传）</li>
 *   <li>有缓冲：buffer 满时 send 阻塞，buffer 空时 receive 阻塞</li>
 *   <li>close 后：send 抛 IllegalStateException；receive 在 buffer 排空后返回 (null, false)</li>
 *   <li>close 幂等：重复 close 不会 panic，但被视作 no-op（与 Go 不同，Go 会 panic）</li>
 *   <li>nil channel：send / receive 永久阻塞；close 抛异常；通过 {@link #nil()} 创建</li>
 * </ul>
 * <p>
 * 接收语义：
 * <ul>
 *   <li>{@link #receive()}：Go 风格便捷方法，关闭后返回 null（无法区分"零值"与"关闭"）</li>
 *   <li>{@link #receiveOrClosed()}：返回 {@link ReceiveResult}，明确区分 value 与 ok 标志</li>
 * </ul>
 * <p>
 * 事件订阅（供 {@link Select} 等多路复用使用）：
 * <ul>
 *   <li>{@link Event#CHANGED}：send / receive / close 完成时触发</li>
 *   <li>{@link Event#CLOSED}：channel 被关闭时触发</li>
 * </ul>
 * <p>
 * Select waiter 模式支持：
 * <ul>
 *   <li>{@link #registerReceiver()}：注册一个外部 Waiter 作为接收者，由 Select 持有</li>
 *   <li>{@link #registerSender(Object)}：注册一个外部 Waiter 作为发送者（带 value），由 Select 持有</li>
 *   <li>{@link #cancelRegistration(Waiter, boolean)}：取消注册（Select 退出或被抢占时清理）</li>
 * </ul>
 */
public class Channel<T> {
    private final Deque<T> buffer;
    private final int capacity;
    private final boolean nil;
    private boolean closed;

    private final ReentrantLock lock = new ReentrantLock();

    // 无缓冲 / 缓冲已满时，send/receive 各自 park 在自己的 Waiter 上等待对方
    private final Deque<Waiter<T>> sendWaiters = new ArrayDeque<>();
    private final Deque<Waiter<T>> recvWaiters = new ArrayDeque<>();

    // 事件订阅（供 Select 等多路复用使用，无需启线程）
    // CHANGED 在 send/receive/close 完成时触发，CLOSED 在 close 时触发
    private final List<Runnable> changedListeners = new CopyOnWriteArrayList<>();
    private final List<Runnable> closedListeners = new CopyOnWriteArrayList<>();

    public Channel() {
        this(0);
    }

    public Channel(int capacity) {
        if (capacity < 0) {
            throw new IllegalArgumentException("capacity must be >= 0");
        }
        this.capacity = capacity;
        this.buffer = new ArrayDeque<>();
        this.nil = false;
    }

    private Channel(boolean nil) {
        this.capacity = 0;
        this.buffer = null;
        this.nil = nil;
    }

    /**
     * 创建一个 nil channel（仿 Go 中 `var ch chan T` 的语义）。
     */
    public static <T> Channel<T> nil() {
        return new Channel<>(true);
    }

    public boolean isNil() {
        return nil;
    }

    /**
     * 永久阻塞（仅响应中断）。用于 nil channel 的 send/receive。
     * park 可能被虚假唤醒，因此循环直到线程被中断。
     */
    private static void blockForever() throws InterruptedException {
        Thread t = Thread.currentThread();
        while (!Thread.interrupted()) {
            LockSupport.park(t);
        }
        throw new InterruptedException();
    }

    public void send(T value) throws InterruptedException {
        Objects.requireNonNull(value, "value");
        if (nil) {
            blockForever();
            return;
        }
        Waiter<T> myWaiter = null;
        lock.lockInterruptibly();
        try {
            // 关闭检查
            if (closed) {
                throw new IllegalStateException("send on closed channel");
            }
            // 1. 直传：poll 第一个 recv waiter
            if (!recvWaiters.isEmpty()) {
                Waiter<T> rw = recvWaiters.pollFirst();
                rw.deliver(value);
                return;
            }
            // 2. 有缓冲且有空间：放入 buffer
            if (capacity > 0 && buffer.size() < capacity) {
                buffer.offerLast(value);
                return;
            }
            // 3. 无缓冲无 receiver / 缓冲已满：park 在自己的 Waiter 上
            myWaiter = new Waiter<>();
            myWaiter.value = value;
            sendWaiters.offerLast(myWaiter);
        } finally {
            fireListeners(changedListeners);
            lock.unlock();
        }
        if (myWaiter != null) {
            myWaiter.park();
            // 只有 close() 会 cancel send waiter；被取消说明 channel 已关闭，本次 send 失败
            if (myWaiter.cancelled) {
                throw new IllegalStateException("send on closed channel");
            }
        }
    }

    public T receive() throws InterruptedException {
        ReceiveResult<T> r = receiveOrClosed();
        return r.ok() ? r.value() : null;
    }

    public ReceiveResult<T> receiveOrClosed() throws InterruptedException {
        if (nil) {
            blockForever();
            return new ReceiveResult<>(null, false);
        }
        Waiter<T> myWaiter = null;
        lock.lockInterruptibly();
        try {
            if (closed && buffer.isEmpty()) {
                return new ReceiveResult<>(null, false);
            }
            // 1. buffer 非空：先取 buffer（对齐 Go：chanrecv 先排空缓冲，再与阻塞 sender 握手）
            if (!buffer.isEmpty()) {
                T value = buffer.pollFirst();
                // 腾出槽位后把阻塞 sender 的值搬进 buffer，让其完成
                // （否则 sender 会永久阻塞——这正是原设计必须"sendWaiters 优先"的原因）
                moveOneSenderIntoBuffer();
                return new ReceiveResult<>(value, true);
            }
            // 2. buffer 空：直传 poll 第一个 send waiter
            if (!sendWaiters.isEmpty()) {
                Waiter<T> sw = sendWaiters.pollFirst();
                T value = sw.value;
                sw.unpark();
                return new ReceiveResult<>(value, true);
            }
            // 3. park
            myWaiter = new Waiter<>();
            recvWaiters.offerLast(myWaiter);
        } finally {
            fireListeners(changedListeners);
            lock.unlock();
        }
        // 能走到这里说明 myWaiter 一定已赋值（try 块内非 return 路径都会赋值）
        myWaiter.park();
        if (myWaiter.value == null) {
            // 被 close 唤醒：先排空 buffer，再返回 (null, false)
            lock.lock();
            try {
                if (!buffer.isEmpty()) {
                    T value = buffer.pollFirst();
                    return new ReceiveResult<>(value, true);
                }
            } finally {
                lock.unlock();
            }
            // buffer 已空，channel 已关闭
            return new ReceiveResult<>(null, false);
        }
        return new ReceiveResult<>(myWaiter.value, true);
    }

    public boolean trySend(T value) {
        if (nil) return false;
        Objects.requireNonNull(value, "value");
        lock.lock();
        try {
            if (closed) return false;
            if (!recvWaiters.isEmpty()) {
                Waiter<T> rw = recvWaiters.pollFirst();
                rw.deliver(value);
                // 直传给 waiter（如 Select 预注册的接收者）是 select 必须感知的状态变化
                fireListeners(changedListeners);
                return true;
            }
            if (capacity > 0 && buffer.size() < capacity) {
                buffer.offerLast(value);
                return true;
            }
            return false;
        } finally {
            // 只操作 buffer / 失败时不 fire CHANGED，避免 listener 里调用 try 操作时递归触发自己
            lock.unlock();
        }
    }

    public T tryReceive() {
        ReceiveResult<T> r = tryReceiveOrClosed();
        return r.ok() ? r.value() : null;
    }

    public ReceiveResult<T> tryReceiveOrClosed() {
        if (nil) return new ReceiveResult<>(null, false);
        lock.lock();
        try {
            // buffer 优先（Go FIFO）；腾出槽位后把阻塞 sender 的值搬进 buffer
            if (!buffer.isEmpty()) {
                T value = buffer.pollFirst();
                boolean moved = moveOneSenderIntoBuffer();
                if (moved) {
                    // 完成了一个 send waiter（如 Select 预注册的发送者），select 需要感知
                    fireListeners(changedListeners);
                }
                return new ReceiveResult<>(value, true);
            }
            if (!sendWaiters.isEmpty()) {
                Waiter<T> sw = sendWaiters.pollFirst();
                sw.unpark();
                // 消费了 send waiter（如 Select 预注册的发送者），select 需要感知
                fireListeners(changedListeners);
                return new ReceiveResult<>(sw.value, true);
            }
            return new ReceiveResult<>(null, false);
        } finally {
            // 只操作 buffer / 失败时不 fire CHANGED，避免 listener 里调用 try 操作时递归触发自己
            lock.unlock();
        }
    }

    public void close() {
        if (nil) {
            throw new UnsupportedOperationException("close on nil channel");
        }
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            // 唤醒所有直接 park 的 waiters
            for (Waiter<T> sw : sendWaiters) sw.cancel();
            for (Waiter<T> rw : recvWaiters) rw.cancel();
            sendWaiters.clear();
            recvWaiters.clear();
        } finally {
            fireListeners(closedListeners);
            // close 也是一种 state change，也触发 CHANGED（供 Select 等使用）
            fireListeners(changedListeners);
            lock.unlock();
        }
    }

    public boolean isClosed() {
        if (nil) return false;
        lock.lock();
        try {
            return closed;
        } finally {
            lock.unlock();
        }
    }

    public int capacity() {
        return capacity;
    }

    public int size() {
        if (nil) return 0;
        lock.lock();
        try {
            return buffer.size();
        } finally {
            lock.unlock();
        }
    }

    // ============= 便捷 API =============

    /**
     * 消费 channel 直到 close（仿 Go 的 {@code for v := range ch}）。
     * <p>
     * 对每个元素执行 {@code action}；{@code action.test} 返回 {@code false} 时提前终止。
     * 使用 {@link java.util.function.Predicate}（原生 {@code boolean}）而不是
     * {@code Function<T, Boolean>}，避免"返回 null 与返回 false"的歧义。
     *
     * @param action 对每个元素执行的操作；返回 {@code false} 提前终止
     * @return {@code true} 表示消费到 channel close 自然结束；{@code false} 表示谓词提前终止
     * @throws InterruptedException 线程被中断
     */
    public boolean forEach(java.util.function.Predicate<T> action) throws InterruptedException {
        Objects.requireNonNull(action, "action");
        while (true) {
            ReceiveResult<T> r = receiveOrClosed();
            if (!r.ok()) {
                return true; // 消费到 close，自然结束
            }
            if (!action.test(r.value())) {
                return false; // 谓词返回 false，提前终止
            }
        }
    }

    // ============= 单向 channel 视图 =============

    /**
     * 返回 send-only 视图（仿 Go 的 {@code chan<- T}）。
     * <p>
     * 只能调用 send / trySend / close / on；不能 receive。
     */
    public SendOnlyChannel<T> sendOnly() {
        return new SendOnlyChannel<>(this);
    }

    /**
     * 返回 receive-only 视图（仿 Go 的 {@code <-chan T}）。
     * <p>
     * 只能调用 receive / tryReceive / forEach / on；不能 send。
     */
    public ReceiveOnlyChannel<T> receiveOnly() {
        return new ReceiveOnlyChannel<>(this);
    }

    // ============= Select waiter 模式支持 =============

    /**
     * 注册一个外部 Waiter 作为接收者。
     * <p>
     * 用于 {@link Select}：Select 在 channel 上预占一个位置，当有 sender 写入时，
     * sender 会直接交付到该 Waiter（不会进入 buffer），由 Select 读取。
     *
     * @param external 由 Select 创建并持有的 Waiter
     * @return true 表示 channel 已关闭（且 buffer 空），Waiter 立即被 cancel；
     *         false 表示成功注册（包含 nil channel：永远不会被 ready，由 Select 跳过）
     */
    boolean registerReceiver(Waiter<T> external) {
        if (nil) {
            // nil channel：case 永远不会被选中（与 Go 一致）
            // 不标记 ready/cancelled，让它一直"未就绪"
            return false;
        }
        lock.lock();
        try {
            if (closed && buffer.isEmpty()) {
                external.cancelled = true;
                external.ready = true;
                return true;
            }
            // 立即可消费：先取 buffer（Go FIFO），腾出槽位后处理阻塞 sender
            if (!buffer.isEmpty()) {
                external.value = buffer.pollFirst();
                external.ready = true;
                if (moveOneSenderIntoBuffer()) {
                    // 完成了一个 send waiter，select 需要感知（它可能在另一个 select 手里）
                    fireListeners(changedListeners);
                }
                return false;
            }
            if (!sendWaiters.isEmpty()) {
                Waiter<T> sw = sendWaiters.pollFirst();
                external.value = sw.value;
                external.ready = true;
                sw.unpark();
                return false;
            }
            // 排队
            recvWaiters.offerLast(external);
            return false;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 注册一个外部 Waiter 作为发送者（已放入 value）。
     * <p>
     * 用于 {@link Select}：Select 在 channel 上预占一个发送位置。
     * <p>
     * 关键：<b>即使 buffer 有空间，也先排队到 sendWaiters</b>，不直接放入 buffer。
     * 这样保证：如果 select 没有 pick 这个 case，value 不会被遗留到 buffer 里（避免 ghost write）。
     * 真正放入 buffer / 交付给 receiver 的动作，由后续的 receiver 来完成。
     *
     * @param external 由 Select 创建并持有的 Waiter，value 字段已设置
     * @return true 表示 channel 已关闭，Waiter 立即被 cancel；false 表示成功注册
     */
    boolean registerSender(Waiter<T> external) {
        if (nil) {
            // nil channel：case 永远不会被选中（与 Go 一致）
            return false;
        }
        Objects.requireNonNull(external.value, "value");
        lock.lock();
        try {
            if (closed) {
                external.cancelled = true;
                external.value = null;
                external.ready = true;
                return true;
            }
            // 立即可发送：直传给 receiver（不经过 buffer）
            if (!recvWaiters.isEmpty()) {
                Waiter<T> rw = recvWaiters.pollFirst();
                rw.deliver(external.value);
                external.value = null; // 表示已交付
                external.ready = true;
                return false;
            }
            // 即使 buffer 有空间，也排队到 sendWaiters（避免 select 未 pick 时产生 ghost write）
            sendWaiters.offerLast(external);
            return false;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 取消一个外部 Waiter 的注册。
     *
     * @param external 要取消的 Waiter
     * @param isSend   true 表示从 sendWaiters 移除，false 表示从 recvWaiters 移除
     * @return true 表示成功移除，false 表示 Waiter 不在队列中（可能已被消费）
     */
    boolean cancelRegistration(Waiter<T> external, boolean isSend) {
        if (nil) return false;
        lock.lock();
        try {
            boolean removed = isSend ? sendWaiters.remove(external) : recvWaiters.remove(external);
            if (removed) {
                external.cancelled = true;
                external.ready = true;
            }
            return removed;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 缓冲区刚腾出槽位时，把队首阻塞的 send waiter 的值搬进 buffer，并令其 send 完成。
     * <p>
     * 支撑 Go 式"buffer 优先"接收：每排空一个槽位就唤醒一个阻塞的 sender 填回，
     * 保持缓冲区满载，sender 不被饿死。搬入的是 sender 的 value（offerLast 到队尾），
     * 因此不破坏 FIFO 顺序。
     *
     * @return 是否真的搬移了一个 sender（false：无非缓冲 channel 或没有阻塞的 sender）
     */
    private boolean moveOneSenderIntoBuffer() {
        if (capacity <= 0 || sendWaiters.isEmpty()) {
            return false;
        }
        if (buffer.size() >= capacity) {
            return false;
        }
        Waiter<T> sw = sendWaiters.pollFirst();
        buffer.offerLast(sw.value);
        sw.unpark(); // sender 的 send() 以"值已入 buffer"完成
        return true;
    }

    // ============= 事件订阅 =============

    public enum Event { CHANGED, CLOSED }

    /**
     * 订阅 channel 事件。
     * <ul>
     *   <li>{@code CHANGED}：send / receive / close 完成时触发；
     *       trySend / tryReceive 在<b>直接交付给 waiter</b>（而非只操作 buffer）时也会触发，
     *       因为那是 Select 等预注册方必须感知的状态变化</li>
     *   <li>{@code CLOSED}：channel 被关闭时触发</li>
     * </ul>
     * listener 在 channel 持锁状态下被调用；listener 应该只做非阻塞操作
     * （如 {@code trySend} / {@code tryReceiveOrClosed}）。
     */
    public AutoCloseable on(Event event, Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        if (nil) {
            return () -> {};
        }
        List<Runnable> list = listFor(event);
        list.add(listener);
        return () -> list.remove(listener);
    }

    private List<Runnable> listFor(Event event) {
        return switch (event) {
            case CHANGED -> changedListeners;
            case CLOSED -> closedListeners;
        };
    }

    private static void fireListeners(List<Runnable> listeners) {
        for (Runnable r : listeners) {
            try {
                r.run();
            } catch (Throwable ignored) {}
        }
    }

    /**
     * 接收结果（仿 Go 的 (value, ok) 二元组）。
     */
    public static final class ReceiveResult<T> {
        private final T value;
        private final boolean ok;

        private ReceiveResult(T value, boolean ok) {
            this.value = value;
            this.ok = ok;
        }

        public T value() { return value; }
        public boolean ok() { return ok; }

        @Override
        public String toString() {
            return ok ? "(" + value + ", ok)" : "(<none>)";
        }
    }

    /**
     * 内部 Waiter：用于无缓冲 / 缓冲已满时的直传握手，以及 Select 的预注册。
     * <p>
     * sendWaiters 中的 Waiter：sender 已放入 value，等待 receiver 拿走
     * <br>recvWaiters 中的 Waiter：receiver 等待 sender 写入 value
     * <p>
     * 包级私有，供 {@link Select} 持有。
     */
    static final class Waiter<T> {
        T value;
        // ready/cancelled 会被持有方（Select 等）无锁读取，必须 volatile
        volatile boolean ready;
        volatile boolean cancelled;
        final ReentrantLock lock = new ReentrantLock();
        final Condition cond = lock.newCondition();

        // recv waiter 等待 sender 写入
        void deliver(T v) {
            lock.lock();
            try {
                this.value = v;
                this.ready = true;
                cond.signal();
            } finally {
                lock.unlock();
            }
        }

        // send waiter 已放入 value，等待 receiver 拿走后被唤醒
        void unpark() {
            lock.lock();
            try {
                this.ready = true;
                cond.signal();
            } finally {
                lock.unlock();
            }
        }

        // close 唤醒
        void cancel() {
            lock.lock();
            try {
                this.cancelled = true;
                this.ready = true;
                cond.signal();
            } finally {
                lock.unlock();
            }
        }

        void park() throws InterruptedException {
            lock.lock();
            try {
                while (!ready) {
                    cond.await();
                }
            } finally {
                lock.unlock();
            }
        }
    }
}
