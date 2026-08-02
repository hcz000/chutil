package com.example.chutil.util;

import java.util.concurrent.CancellationException;

/**
 * 仿 Go 的 context.Canceled 错误。
 * <p>
 * 当 context 主动调用 {@code cancel(null)} 或 {@code cancel()} 时，使用此错误。
 */
public class CanceledException extends CancellationException {
    public CanceledException() {
        super("context canceled");
    }
    public CanceledException(String message) {
        super(message);
    }
}
