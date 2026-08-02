package com.example.chutil.util;

import java.util.concurrent.TimeoutException;

/**
 * 仿 Go 的 context.DeadlineExceeded 错误。
 * <p>
 * 当 context 触发 deadline 超时时，使用此错误。
 */
public class DeadlineExceededException extends TimeoutException {
    public DeadlineExceededException() {
        super("context deadline exceeded");
    }
    public DeadlineExceededException(String message) {
        super(message);
    }
}
