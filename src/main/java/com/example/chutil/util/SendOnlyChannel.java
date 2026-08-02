package com.example.chutil.util;

/**
 * Send-only channel 视图（仿 Go 的 {@code chan<- T}）。
 * <p>
 * 通过 {@link Channel#sendOnly()} 获取。只能调用 send 相关方法，
 * 调用 receive 相关方法会抛 {@link UnsupportedOperationException}。
 * <p>
 * 用于 API 设计：把 channel 作为参数传递时，约束 caller 只能 send 不能 receive，
 * 类似 Go 中把 {@code chan<- T} 作为函数参数。
 */
public final class SendOnlyChannel<T> {

    private final Channel<T> ch;

    SendOnlyChannel(Channel<T> ch) {
        this.ch = ch;
    }

    public void send(T value) throws InterruptedException {
        ch.send(value);
    }

    public boolean trySend(T value) {
        return ch.trySend(value);
    }

    public void close() {
        ch.close();
    }

    public boolean isClosed() {
        return ch.isClosed();
    }

    public int capacity() {
        return ch.capacity();
    }

    /**
     * 订阅 channel 事件。事件触发时 listener 仍能看到 receive 端的状态变化，
     * 但 listener 本身不能调用 receive 方法。
     */
    public AutoCloseable on(Channel.Event event, Runnable listener) {
        return ch.on(event, listener);
    }

    // 禁止 receive：调用时直接抛异常
    public T tryReceiveOp() {
        throw new UnsupportedOperationException("send-only channel cannot receive");
    }

    public Channel.ReceiveResult<T> tryReceiveOrClosedOp() {
        throw new UnsupportedOperationException("send-only channel cannot receive");
    }
}
