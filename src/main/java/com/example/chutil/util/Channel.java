package com.example.chutil.util;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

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

    // select 的 claim 必须串行化，避免两个 channel 操作分别 claim 对端 waiter 时互相穿插。
    private static final Object SELECT_CLAIM_LOCK = new Object();

    // 无缓冲 / 缓冲已满时，send/receive 各自 park 在自己的 Waiter 上等待对方
    private final Deque<Waiter<T>> sendWaiters = new ArrayDeque<>();
    private final Deque<Waiter<T>> recvWaiters = new ArrayDeque<>();

    // 轻量级事件订阅：volatile 数组 + 专用锁，避免 CopyOnWriteArrayList 的迭代器分配开销
    private volatile Runnable[] changedListeners = EMPTY_LISTENERS;
    private volatile Runnable[] closedListeners = EMPTY_LISTENERS;
    private final Object listenerLock = new Object();
    private static final Runnable[] EMPTY_LISTENERS = new Runnable[0];

    // Waiter 对象池化：减少高频 send/receive 的 GC 压力（仿 Go 的 sudog pool）
    private static final int WAITER_POOL_CAPACITY = 16;
    private static final ThreadLocal<ArrayDeque<Waiter<?>>> WAITER_POOL =
            ThreadLocal.withInitial(ArrayDeque::new);

    public Channel() {
        this(0);
    }

    public Channel(int capacity) {
        if (capacity < 0) {
            throw new IllegalArgumentException("capacity 必须大于等于 0");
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
        boolean changed = false;
        lock.lockInterruptibly();
        try {
            // 关闭检查
            if (closed) {
                throw new IllegalStateException("不能向已关闭的 channel 发送数据");
            }
            // 1. 直传：poll 第一个 recv waiter
            while (!recvWaiters.isEmpty()) {
                Waiter<T> rw = recvWaiters.peekFirst();
                if (!rw.tryClaim()) {
                    recvWaiters.pollFirst();
                    rw.cancel();
                    continue;
                }
                recvWaiters.pollFirst();
                rw.deliver(value);
                rw.finishSelection();
                changed = true;
                return;
            }
            // 2. 有缓冲且有空间：放入 buffer
            if (capacity > 0 && buffer.size() < capacity) {
                buffer.offerLast(value);
                changed = true;
                return;
            }
            // 3. 无缓冲无 receiver / 缓冲已满：park 在自己的 Waiter 上
            myWaiter = borrowWaiter();
            myWaiter.value = value;
            sendWaiters.offerLast(myWaiter);
            changed = true;
        } finally {
            unlockAndFireChanged(changed);
        }
        if (myWaiter != null) {
            try {
                try {
                    myWaiter.park();
                } catch (InterruptedException e) {
                    // 抛出中断异常前，移除尚未提交的发送操作。
                    if (cancelRegistration(myWaiter, true)) {
                        throw e;
                    }
                }
                // 只有 close() 会 cancel send waiter；被取消说明 channel 已关闭，本次 send 失败
                if (myWaiter.cancelled) {
                    throw new IllegalStateException("不能向已关闭的 channel 发送数据");
                }
            } finally {
                poolWaiter(myWaiter);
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
        boolean changed = false;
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
                changed = true;
                return new ReceiveResult<>(value, true);
            }
            // 2. buffer 空：直传 poll 第一个 send waiter
            while (!sendWaiters.isEmpty()) {
                Waiter<T> sw = sendWaiters.peekFirst();
                if (!sw.tryClaim()) {
                    sendWaiters.pollFirst();
                    sw.cancel();
                    continue;
                }
                sendWaiters.pollFirst();
                T value = sw.value;
                sw.unpark();
                sw.finishSelection();
                changed = true;
                return new ReceiveResult<>(value, true);
            }
            // 3. park
            myWaiter = borrowWaiter();
            recvWaiters.offerLast(myWaiter);
            changed = true;
        } finally {
            unlockAndFireChanged(changed);
        }
        // 能走到这里说明 myWaiter 一定已赋值（try 块内非 return 路径都会赋值）
        try {
            try {
                myWaiter.park();
            } catch (InterruptedException e) {
                // 抛出中断异常前，移除尚未提交的接收操作。
                if (cancelRegistration(myWaiter, false)) {
                    throw e;
                }
            }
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
        } finally {
            poolWaiter(myWaiter);
        }
    }

    public boolean trySend(T value) {
        if (nil) return false;
        Objects.requireNonNull(value, "value");
        boolean changed = false;
        lock.lock();
        try {
            if (closed) return false;
            while (!recvWaiters.isEmpty()) {
                Waiter<T> rw = recvWaiters.peekFirst();
                if (!rw.tryClaim()) {
                    recvWaiters.pollFirst();
                    rw.cancel();
                    continue;
                }
                recvWaiters.pollFirst();
                rw.deliver(value);
                rw.finishSelection();
                changed = true;
                return true;
            }
            if (capacity > 0 && buffer.size() < capacity) {
                buffer.offerLast(value);
                changed = true;
                return true;
            }
            return false;
        } finally {
            unlockAndFireChanged(changed);
        }
    }

    public T tryReceive() {
        ReceiveResult<T> r = tryReceiveOrClosed();
        return r.ok() ? r.value() : null;
    }

    public ReceiveResult<T> tryReceiveOrClosed() {
        if (nil) return new ReceiveResult<>(null, false);
        boolean changed = false;
        lock.lock();
        try {
            // buffer 优先（Go FIFO）；腾出槽位后把阻塞 sender 的值搬进 buffer
            if (!buffer.isEmpty()) {
                T value = buffer.pollFirst();
                moveOneSenderIntoBuffer();
                changed = true;
                return new ReceiveResult<>(value, true);
            }
            while (!sendWaiters.isEmpty()) {
                Waiter<T> sw = sendWaiters.peekFirst();
                if (!sw.tryClaim()) {
                    sendWaiters.pollFirst();
                    sw.cancel();
                    continue;
                }
                sendWaiters.pollFirst();
                sw.unpark();
                sw.finishSelection();
                changed = true;
                return new ReceiveResult<>(sw.value, true);
            }
            return new ReceiveResult<>(null, false);
        } finally {
            unlockAndFireChanged(changed);
        }
    }

    public void close() {
        if (nil) {
            throw new UnsupportedOperationException("不能关闭 nil channel");
        }
        Runnable[] closedToFire = EMPTY_LISTENERS;
        Runnable[] changedToFire = EMPTY_LISTENERS;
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
            closedToFire = closedListeners;
            changedToFire = changedListeners;
        } finally {
            lock.unlock();
        }
        fireListeners(closedToFire);
        // close 也是一种 state change，也触发 CHANGED（供 Select 等使用）
        fireListeners(changedToFire);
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
        Runnable[] changedToFire = EMPTY_LISTENERS;
        lock.lock();
        try {
            if (closed && buffer.isEmpty()) {
                if (!external.tryClaim()) {
                    return false;
                }
                external.cancelled = true;
                external.ready = true;
                external.finishSelection();
                return true;
            }
            // 立即可消费：先取 buffer（Go FIFO），腾出槽位后处理阻塞 sender
            if (!buffer.isEmpty()) {
                if (!external.tryClaim()) {
                    return false;
                }
                external.value = buffer.pollFirst();
                external.ready = true;
                external.finishSelection();
                changedToFire = changedListeners;
                if (moveOneSenderIntoBuffer()) {
                    // 完成了一个 send waiter，select 需要感知（它可能在另一个 select 手里）
                }
                return false;
            }
            while (!sendWaiters.isEmpty()) {
                Waiter<T> candidate = sendWaiters.peekFirst();
                if (!candidate.isActive()) {
                    sendWaiters.pollFirst();
                    candidate.cancel();
                    continue;
                }
                if (claimPair(candidate, external)) {
                    sendWaiters.pollFirst();
                    external.value = candidate.value;
                    external.ready = true;
                    candidate.unpark();
                    candidate.finishSelection();
                    external.finishSelection();
                    changedToFire = changedListeners;
                    return false;
                }
                if (!external.isActive()) {
                    return false;
                }
                sendWaiters.pollFirst();
                candidate.cancel();
            }
            // 排队
            recvWaiters.offerLast(external);
            return false;
        } finally {
            lock.unlock();
            fireListeners(changedToFire);
        }
    }

    /**
     * 注册一个外部 Waiter 作为发送者（已放入 value）。
     * <p>
     * 用于 {@link Select}：Select 在 channel 上预占一个发送位置。
     * <p>
     * buffer 有空间时，send case 会先确认 select 获胜，再提交到 buffer；
     * buffer 已满时则排队，等 receiver 腾出空间后提交；交付给 receiver 的动作由对端完成。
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
        Runnable[] changedToFire = EMPTY_LISTENERS;
        lock.lock();
        try {
            if (closed) {
                if (!external.tryClaim()) {
                    return true;
                }
                external.cancelled = true;
                external.value = null;
                external.ready = true;
                external.finishSelection();
                return true;
            }
            // 立即可发送：直传给 receiver（不经过 buffer）
            while (!recvWaiters.isEmpty()) {
                Waiter<T> rw = recvWaiters.peekFirst();
                if (!rw.isActive()) {
                    recvWaiters.pollFirst();
                    rw.cancel();
                    continue;
                }
                if (!claimPair(rw, external)) {
                    if (!external.isActive()) {
                        return false;
                    }
                    recvWaiters.pollFirst();
                    rw.cancel();
                    continue;
                }
                recvWaiters.pollFirst();
                rw.deliver(external.value);
                external.value = null; // 表示已交付
                external.ready = true;
                rw.finishSelection();
                external.finishSelection();
                changedToFire = changedListeners;
                return false;
            }
            if (capacity > 0 && buffer.size() < capacity) {
                if (!external.tryClaim()) {
                    return false;
                }
                buffer.offerLast(external.value);
                external.value = null;
                external.ready = true;
                external.finishSelection();
                changedToFire = changedListeners;
                return false;
            }
            // 没有可提交的 receiver 且 buffer 已满时排队，等 receiver 真正提交该 send。
            sendWaiters.offerLast(external);
            return false;
        } finally {
            lock.unlock();
            fireListeners(changedToFire);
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
     * 在同一个临界区内 claim 两个 select waiter。
     * 先 claim 队列中的对端，失败时不会提前占用当前 waiter。
     */
    private static boolean claimPair(Waiter<?> peer, Waiter<?> current) {
        synchronized (SELECT_CLAIM_LOCK) {
            if (!peer.isActive() || !current.isActive()) {
                return false;
            }
            if (!peer.tryClaimUnlocked()) {
                return false;
            }
            return current.tryClaimUnlocked();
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
        while (!sendWaiters.isEmpty()) {
            Waiter<T> sw = sendWaiters.peekFirst();
            if (!sw.tryClaim()) {
                sendWaiters.pollFirst();
                sw.cancel();
                continue;
            }
            sendWaiters.pollFirst();
            buffer.offerLast(sw.value);
            sw.unpark();
            sw.finishSelection();
            return true;
        }
        return false;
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
     * listener 在 channel 解锁后被调用，可以执行阻塞或跨 channel 操作。
     * 回调异常会被隔离，不影响 channel 的状态更新。
     */
    public AutoCloseable on(Event event, Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        if (nil) {
            return () -> {};
        }
        synchronized (listenerLock) {
            Runnable[] old = listFor(event);
            Runnable[] next = new Runnable[old.length + 1];
            System.arraycopy(old, 0, next, 0, old.length);
            next[old.length] = listener;
            setListFor(event, next);
        }
        return () -> {
            synchronized (listenerLock) {
                Runnable[] old = listFor(event);
                int idx = java.util.Arrays.asList(old).indexOf(listener);
                if (idx < 0) return;
                Runnable[] next = new Runnable[old.length - 1];
                System.arraycopy(old, 0, next, 0, idx);
                System.arraycopy(old, idx + 1, next, idx, old.length - idx - 1);
                setListFor(event, next);
            }
        };
    }

    private Runnable[] listFor(Event event) {
        return switch (event) {
            case CHANGED -> changedListeners;
            case CLOSED -> closedListeners;
        };
    }

    private void setListFor(Event event, Runnable[] arr) {
        switch (event) {
            case CHANGED -> changedListeners = arr;
            case CLOSED -> closedListeners = arr;
        }
    }

    private void unlockAndFireChanged(boolean changed) {
        Runnable[] listeners = changed ? changedListeners : EMPTY_LISTENERS;
        lock.unlock();
        if (changed) {
            fireListeners(listeners);
        }
    }

    private static void fireListeners(Runnable[] listeners) {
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

    // ============= Waiter 对象池 =============

    /**
     * 从线程本地池中借出一个 Waiter，重置其状态后复用。
     * 锁获取保证与上一次使用者的 happens-before 关系。
     */
    @SuppressWarnings("unchecked")
    private static <T> Waiter<T> borrowWaiter() {
        ArrayDeque<Waiter<?>> pool = WAITER_POOL.get();
        Waiter<T> w = (Waiter<T>) pool.pollFirst();
        if (w == null) {
            return new Waiter<>();
        }
        w.lock.lock();
        try {
            w.value = null;
            w.ready = false;
            w.cancelled = false;
        } finally {
            w.lock.unlock();
        }
        return w;
    }

    /**
     * 将 Waiter 归还到线程本地池。池满时直接丢弃。
     */
    private static void poolWaiter(Waiter<?> waiter) {
        if (waiter == null) return;
        waiter.lock.lock();
        try {
            // Waiter 可能保存过业务 payload，归还前必须断开引用。
            waiter.value = null;
            waiter.selectActive = null;
            waiter.selectClaim = null;
            waiter.selectCommit = null;
            waiter.ready = false;
            waiter.cancelled = false;
        } finally {
            waiter.lock.unlock();
        }
        ArrayDeque<Waiter<?>> pool = WAITER_POOL.get();
        if (pool.size() < WAITER_POOL_CAPACITY) {
            pool.offerFirst(waiter);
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
        volatile T value;
        volatile BooleanSupplier selectActive;
        volatile BooleanSupplier selectClaim;
        volatile Runnable selectCommit;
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

        boolean tryClaim() {
            synchronized (SELECT_CLAIM_LOCK) {
                return tryClaimUnlocked();
            }
        }

        private boolean tryClaimUnlocked() {
            BooleanSupplier claim = selectClaim;
            return claim == null || claim.getAsBoolean();
        }

        boolean isActive() {
            BooleanSupplier active = selectActive;
            return active == null || active.getAsBoolean();
        }

        void finishSelection() {
            Runnable commit = selectCommit;
            if (commit != null) {
                commit.run();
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
