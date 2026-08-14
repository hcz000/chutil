package com.example.chutil.util;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Go 风格的多路复用 select。
 * <p>
 * 关键设计：<b>waiter 模式</b>
 * <ul>
 *   <li><b>零线程</b>：不启任何线程；通过 channel 的预注册 Waiter + 事件订阅 + latch.await 实现等待</li>
 *   <li><b>防幽灵写入</b>：send case 先确认 select 获胜，再提交操作
 *       <ul>
 *         <li>send case：buffer 有空间时，select 获胜后直接提交；buffer 已满时排队等待 receiver；
 *             未选中的 waiter 在 cleanup 时被取消</li>
 *         <li>receive case：把 waiter 排队到 channel.recvWaiters，sender 来时直接交付给这个 waiter
 *             （不经过 buffer）</li>
 *       </ul>
 *   </li>
 *   <li><b>支持 close 触发</b>：channel 关闭时未选中的 case 也能识别（(null, false)）</li>
 *   <li><b>支持 nil channel</b>：nil channel 的 case 永远不会就绪（与 Go 一致）</li>
 * </ul>
 * <p>
 * 由于 Java 泛型不协变，cases 中的 channel 元素类型可以不同（结果统一为 {@code Object}）。
 */
public final class Select {

    private Select() {}

    public static SelectResult<Object> select(SelectCase<?>... cases) throws InterruptedException {
        if (cases == null || cases.length == 0) {
            throw new IllegalArgumentException("至少需要提供一个 case");
        }

        int n = cases.length;
        int defaultIndex = -1;
        AtomicInteger winner = new AtomicInteger(-1);
        AtomicReference<Object> resultValue = new AtomicReference<>();
        AtomicReference<Boolean> resultOk = new AtomicReference<>(false);
        CountDownLatch latch = new CountDownLatch(1);

        // 持有所有预注册的 Waiter，select 完成后统一取消未消费的
        List<Entry> entries = new ArrayList<>(n);

        try {
            for (int i = 0; i < n; i++) {
                SelectCase<?> c = cases[i];
                if (c.isDefault()) {
                    defaultIndex = i;
                    continue;
                }

                @SuppressWarnings({"unchecked", "rawtypes"})
                Channel rawCh = c.getChannel();
                Channel.Waiter<Object> w = new Channel.Waiter<>();
                boolean isSend = c.isSend();
                Entry e = new Entry(c, w, isSend);
                entries.add(e);
                final int idx = i;
                w.selectActive = () -> winner.get() < 0;
                w.selectClaim = () -> winner.compareAndSet(-1, idx);
                w.selectCommit = () -> {
                    if (winner.get() == idx) {
                        fillResult(e, resultValue, resultOk);
                        latch.countDown();
                    }
                };

                // 1. 先订阅 CHANGED，再注册 Waiter。
                //    若顺序颠倒，注册与订阅之间对端交付的事件会被漏掉 → select 永久阻塞。
                //    先订阅后注册可保证：注册之后的任何交付都会触发 CHANGED，
                //    而注册时同步就绪（含已 close/已 deliver/buffer 已有值）的情况由步骤 3 兜底。
                final Channel.Waiter<Object> myWaiter = w;
                e.subscription = c.getChannel().on(Channel.Event.CHANGED, () -> {
                    if (myWaiter.ready && myWaiter.tryClaim()) {
                        myWaiter.finishSelection();
                    }
                });

                // 2. 在 channel 上预注册一个 Waiter
                if (winner.get() >= 0) {
                    break;
                }
                if (isSend) {
                    w.value = c.getValue();
                    rawCh.registerSender(w);
                } else {
                    rawCh.registerReceiver(w);
                }

                // 3. 注册时如果立即就绪，立刻结算
                if (w.ready) {
                    if (winner.get() < 0 && w.tryClaim()) {
                        w.finishSelection();
                    }
                    break;
                }
            }

            // 所有 case 都没就绪 → default
            if (winner.get() < 0 && defaultIndex >= 0) {
                return new SelectResult<>(defaultIndex, null, false);
            }

            // 等待任意 case 触发（不占 CPU）
            latch.await();
            int w = winner.get();
            return new SelectResult<>(w, resultValue.get(), resultOk.get());
        } finally {
            // 防幽灵写入：取消所有事件订阅 + 取消未消费的 Waiter
            for (Entry e : entries) {
                if (e.subscription != null) {
                    try { e.subscription.close(); } catch (Exception ignored) {}
                }
                if (!e.waiter.ready) {
                    // 未被对端消费，cancel 掉
                    @SuppressWarnings({"unchecked", "rawtypes"})
                    Channel rawCh = e.case_.getChannel();
                    rawCh.cancelRegistration(e.waiter, e.isSend);
                }
            }
        }
    }

    /**
     * 根据 Waiter 状态填充结果。
     */
    private static void fillResult(Entry e,
                                   AtomicReference<Object> resultValue,
                                   AtomicReference<Boolean> resultOk) {
        if (e.isSend) {
            // send case: value 是 caller 自己传入的，result 只需反映 ok
            resultValue.set(e.case_.getValue());
            resultOk.set(!e.waiter.cancelled);
        } else {
            // receive case: value 来自对端交付，ok 由 cancelled 决定
            resultValue.set(e.waiter.value);
            resultOk.set(!e.waiter.cancelled);
        }
    }

    private static final class Entry {
        final SelectCase<?> case_;
        final Channel.Waiter<Object> waiter;
        final boolean isSend;
        AutoCloseable subscription;

        Entry(SelectCase<?> case_, Channel.Waiter<Object> waiter, boolean isSend) {
            this.case_ = case_;
            this.waiter = waiter;
            this.isSend = isSend;
        }
    }

    // 结果
    public static class SelectResult<T> {
        private final int index;
        private final T value;
        private final boolean ok;

        public SelectResult(int index, T value, boolean ok) {
            this.index = index;
            this.value = value;
            this.ok = ok;
        }

        public int getIndex() { return index; }
        public T getValue() { return value; }
        public boolean isOk() { return ok; }
    }

    // Case
    public static class SelectCase<T> {
        private final Channel<T> channel;
        private final T value;
        private final boolean send;
        private final boolean def;

        private SelectCase(Channel<T> channel, T value, boolean send, boolean def) {
            this.channel = channel;
            this.value = value;
            this.send = send;
            this.def = def;
        }

        public static <T> SelectCase<T> send(Channel<T> ch, T value) {
            return new SelectCase<>(ch, value, true, false);
        }

        public static <T> SelectCase<T> receive(Channel<T> ch) {
            return new SelectCase<>(ch, null, false, false);
        }

        public static <T> SelectCase<T> defaultCase() {
            return new SelectCase<>(null, null, false, true);
        }

        public Channel<T> getChannel() { return channel; }
        public T getValue() { return value; }
        public boolean isSend() { return send; }
        public boolean isDefault() { return def; }
    }
}
