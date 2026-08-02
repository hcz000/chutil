package com.example.chutil.util;

import java.time.Duration;

public interface Context {
    // 返回上下文是否已取消
    boolean isCancelled();

    // 返回取消原因（如果有）
    Throwable getCancellationCause();

    // 监听取消事件
    void addListener(Runnable listener);

    // 工具方法：检查是否超时
    boolean isTimeout();
}
