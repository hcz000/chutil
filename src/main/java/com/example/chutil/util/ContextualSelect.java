package com.example.chutil.util;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 带 Context 的 select：任意 case 触发或 context 取消时返回。
 * <p>
 * 关键设计：<b>零线程</b>
 * <ul>
 *   <li>不启任何线程</li>
 *   <li>把 ctx.Done() 当作一个 receive case 一起参与 select</li>
 *   <li>Go 风格：<code>select { case v := <-ch: ...; case <-ctx.Done(): ... }</code></li>
 * </ul>
 */
public final class ContextualSelect {

    private ContextualSelect() {}

    /**
     * 带 Context 的 select：当任意 case 触发，或 context 取消时返回。
     *
     * @param ctx    上下文
     * @param cases  select cases（不应包含 ctx.Done()，本方法会自动添加）
     * @return SelectResult，winner 可能是 ctx.Done case（index = cases.length）
     * @throws InterruptedException 线程被中断
     */
    @SafeVarargs
    public static Select.SelectResult<Object> selectWithContext(
            Ctx ctx,
            Select.SelectCase<?>... cases) throws InterruptedException {

        if (ctx == null) {
            throw new IllegalArgumentException("ctx 不能为 null");
        }
        if (cases == null || cases.length == 0) {
            throw new IllegalArgumentException("至少需要提供一个 case");
        }

        // ctx.Done case 的 index
        int ctxCaseIndex = cases.length;

        AtomicInteger winner = new AtomicInteger(-1);
        AtomicReference<Object> resultValue = new AtomicReference<>();
        AtomicReference<Boolean> resultOk = new AtomicReference<>(false);
        CountDownLatch latch = new CountDownLatch(1);
        int defaultIndex = -1;

        // 用于清理
        List<AutoCloseable> subscriptions = new ArrayList<>();
        List<RegisteredWaiter> registeredWaiters = new ArrayList<>();

        try {
            // 注册原 cases
            for (int i = 0; i < cases.length; i++) {
                if (cases[i].isDefault()) {
                    defaultIndex = i;
                }
                registerCase(cases[i], i, winner, resultValue, resultOk,
                        latch, subscriptions, registeredWaiters);
            }
            // 注册 ctx.Done() case
            registerCtxDoneCase(ctx, ctxCaseIndex, winner, resultValue, resultOk,
                    latch, subscriptions, registeredWaiters);

            if (winner.get() < 0 && defaultIndex >= 0) {
                return new Select.SelectResult<>(defaultIndex, null, false);
            }

            // 等待任意 case 触发
            latch.await();
            int w = winner.get();
            return new Select.SelectResult<>(w, resultValue.get(), resultOk.get());
        } finally {
            // 清理所有订阅
            for (AutoCloseable sub : subscriptions) {
                try { sub.close(); } catch (Exception ignored) {}
            }
            // 清理所有未消费的 Waiter（防幽灵写入）
            for (RegisteredWaiter rw : registeredWaiters) {
                if (!rw.waiter.ready) {
                    rw.channel.cancelRegistration(rw.waiter, rw.isSend);
                }
            }
        }
    }

    /**
     * 把 ctx 的取消转换为抛异常的 select。
     * 任何 case 触发时正常返回；context 取消时抛 CanceledException / DeadlineExceededException。
     */
    @SafeVarargs
    public static <T> T selectOrThrow(Ctx ctx,
                                      Select.SelectCase<?>... cases) throws Exception {
        Select.SelectResult<Object> r = selectWithContext(ctx, cases);
        if (r.getIndex() == cases.length) {
            // ctx.Done case 触发
            Throwable cause = ctx.getCancellationCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new CanceledException();
        }
        @SuppressWarnings("unchecked")
        T v = (T) r.getValue();
        return v;
    }

    // ============= 私有辅助方法 =============

    private static void registerCase(Select.SelectCase<?> c,
                                     int idx,
                                     AtomicInteger winner,
                                     AtomicReference<Object> resultValue,
                                     AtomicReference<Boolean> resultOk,
                                     CountDownLatch latch,
                                     List<AutoCloseable> subscriptions,
                                     List<RegisteredWaiter> registeredWaiters) {
        if (c.isDefault()) {
            return; // 不支持 default
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        Channel rawCh = c.getChannel();
        Channel.Waiter<Object> w = new Channel.Waiter<>();
        boolean isSend = c.isSend();
        registeredWaiters.add(new RegisteredWaiter(rawCh, w, isSend));

        // 先订阅 CHANGED，再注册 Waiter（否则注册与订阅之间交付的事件会丢失，select 永久阻塞）
        final int myIdx = idx;
        final Channel.Waiter<Object> myWaiter = w;
        final boolean myIsSend = isSend;
        final Select.SelectCase<?> myCase = c;
        try {
            AutoCloseable sub = c.getChannel().on(Channel.Event.CHANGED, () -> {
                if (myWaiter.ready && winner.compareAndSet(-1, myIdx)) {
                    if (myIsSend) {
                        resultValue.set(myCase.getValue());
                        resultOk.set(!myWaiter.cancelled);
                    } else {
                        resultValue.set(myWaiter.value);
                        resultOk.set(!myWaiter.cancelled);
                    }
                    latch.countDown();
                }
            });
            subscriptions.add(sub);
        } catch (Exception e) {
            // no-op
        }

        // 预注册 Waiter；同步就绪（含已 close / 已 deliver / buffer 已有值）由下方 w.ready 兜底
        if (isSend) {
            w.value = c.getValue();
            rawCh.registerSender(w);
        } else {
            rawCh.registerReceiver(w);
        }

        if (w.ready) {
            if (winner.compareAndSet(-1, idx)) {
                if (isSend) {
                    resultValue.set(c.getValue());
                    resultOk.set(!w.cancelled);
                } else {
                    resultValue.set(w.value);
                    resultOk.set(!w.cancelled);
                }
                latch.countDown();
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void registerCtxDoneCase(Ctx ctx,
                                            int ctxCaseIndex,
                                            AtomicInteger winner,
                                            AtomicReference<Object> resultValue,
                                            AtomicReference<Boolean> resultOk,
                                            CountDownLatch latch,
                                            List<AutoCloseable> subscriptions,
                                            List<RegisteredWaiter> registeredWaiters) {
        // ctx 已经被取消 → 立即触发
        if (ctx.isCancelled()) {
            if (winner.compareAndSet(-1, ctxCaseIndex)) {
                resultValue.set(null);
                resultOk.set(false);
                latch.countDown();
            }
            return;
        }

        Channel<Void> done = ctx.done();

        // 立即检查 done channel 是否已经关闭
        if (done.isClosed()) {
            if (winner.compareAndSet(-1, ctxCaseIndex)) {
                resultValue.set(null);
                resultOk.set(false);
                latch.countDown();
            }
            return;
        }

        // 先订阅 done 的 CLOSED 事件（ctx.cancel 走 CLOSED），再注册 receiver。
        // 顺序颠倒时，cancel 发生在「isClosed 检查」与「订阅」之间的事件会被漏掉 → select 永久阻塞。
        try {
            AutoCloseable sub = done.on(Channel.Event.CLOSED, () -> {
                if (winner.compareAndSet(-1, ctxCaseIndex)) {
                    resultValue.set(null);
                    resultOk.set(false);
                    latch.countDown();
                }
            });
            subscriptions.add(sub);
        } catch (Exception e) {
            // no-op
        }

        // 注册 receiver；若在此瞬间 done 已关闭，w 会立即 ready，由下方兜底
        Channel.Waiter<Void> w = new Channel.Waiter<>();
        done.registerReceiver(w);
        registeredWaiters.add(new RegisteredWaiter((Channel) done, (Channel.Waiter) w, false));

        if (w.ready) {
            if (winner.compareAndSet(-1, ctxCaseIndex)) {
                resultValue.set(null);
                resultOk.set(false);
                latch.countDown();
            }
        }
    }

    private static final class RegisteredWaiter {
        final Channel channel;
        final Channel.Waiter waiter;
        final boolean isSend;

        RegisteredWaiter(Channel channel, Channel.Waiter waiter, boolean isSend) {
            this.channel = channel;
            this.waiter = waiter;
            this.isSend = isSend;
        }
    }
}
