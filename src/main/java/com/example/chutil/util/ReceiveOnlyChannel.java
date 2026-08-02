package com.example.chutil.util;

/**
 * Receive-only channel 视图（仿 Go 的 {@code <-chan T}）。
 * <p>
 * 通过 {@link Channel#receiveOnly()} 获取。只能调用 receive 相关方法，
 * 调用 send 相关方法会抛 {@link UnsupportedOperationException}。
 * <p>
 * 用于 API 设计：把 channel 作为参数传递时，约束 caller 只能 receive 不能 send，
 * 类似 Go 中把 {@code <-chan T} 作为函数参数。
 */
public final class ReceiveOnlyChannel<T> {

    private final Channel<T> ch;

    ReceiveOnlyChannel(Channel<T> ch) {
        this.ch = ch;
    }

    public T receive() throws InterruptedException {
        return ch.receive();
    }

    public Channel.ReceiveResult<T> receiveOrClosed() throws InterruptedException {
        return ch.receiveOrClosed();
    }

    public T tryReceive() {
        return ch.tryReceive();
    }

    public Channel.ReceiveResult<T> tryReceiveOrClosed() {
        return ch.tryReceiveOrClosed();
    }

    /**
     * 消费直到 close（仿 Go 的 {@code for v := range ch}）。{@code action.test} 返回
     * {@code false} 提前终止。
     *
     * @return {@code true} 表示消费到 close 自然结束；{@code false} 表示谓词提前终止
     */
    public boolean forEach(java.util.function.Predicate<T> action) throws InterruptedException {
        return ch.forEach(action);
    }

    public boolean isClosed() {
        return ch.isClosed();
    }

    public int capacity() {
        return ch.capacity();
    }

    public int size() {
        return ch.size();
    }

    /**
     * 订阅 channel 事件。事件触发时 listener 仍能看到 send 端的状态变化，
     * 但 listener 本身不能调用 send 方法。
     */
    public AutoCloseable on(Channel.Event event, Runnable listener) {
        return ch.on(event, listener);
    }

    // 禁止 send：调用时直接抛异常
    public void sendOp(T value) {
        throw new UnsupportedOperationException("receive-only channel cannot send");
    }

    public boolean trySendOp(T value) {
        throw new UnsupportedOperationException("receive-only channel cannot send");
    }
}
