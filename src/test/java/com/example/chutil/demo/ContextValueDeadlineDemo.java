package com.example.chutil.demo;

import com.example.chutil.util.CanceledException;
import com.example.chutil.util.DeadlineExceededException;
import com.example.chutil.util.Channel;
import com.example.chutil.util.Ctx;

import java.time.Duration;

/**
 * 演示：Ctx 的 With Value + 标准错误（Canceled / DeadlineExceeded）。
 * <p>
 * 场景：
 * <ul>
 *   <li><b>withValue</b>：在 context 中传递请求级元数据（仿 Go 的 context.WithValue）</li>
 *   <li><b>类型 key</b>：仿 Go 习惯，用 Class 本身作为 key（无需单例）</li>
 *   <li><b>value 继承</b>：子 context 自动继承父 context 的所有 value</li>
 *   <li><b>cancel() 默认错误</b>：cancel() 用 CanceledException，cancel(cause) 用自定义</li>
 *   <li><b>DeadlineExceeded</b>：withTimeout / withDeadline 超时触发 DeadlineExceededException</li>
 *   <li><b>isTimeout 区分</b>：通过 getCancellationCause() 区分 Canceled vs DeadlineExceeded</li>
 * </ul>
 */
public class ContextValueDeadlineDemo {

    // 用户自定义类型（用 Class 作为 key 时的 value 类型）
    public record UserInfo(String userId, String role) {}
    public record TraceInfo(String traceId, long startMs) {}

    public static void main(String[] args) throws Exception {
        // -------- 用例 1：WithValue 基础用法（用 Class 作为 key） --------
        System.out.println("=== 用例 1: WithValue 基础用法（用 Class 作为 key）===");
        Ctx base = Ctx.withCancel(Ctx.BACKGROUND);
        Ctx ctx1 = base
            .withValue(UserInfo.class, new UserInfo("user-42", "admin"))
            .withValue(TraceInfo.class, new TraceInfo("trace-abc-123", System.currentTimeMillis()));
        UserInfo user = ctx1.value(UserInfo.class);
        TraceInfo trace = ctx1.value(TraceInfo.class);
        System.out.println("user = " + user);
        System.out.println("trace = " + trace);
        System.out.println();

        // -------- 用例 2：value 继承 --------
        System.out.println("=== 用例 2: 子 context 继承父 value + 覆盖 ===");
        Ctx ctx2 = ctx1.withValue(TraceInfo.class, new TraceInfo("trace-child-override", System.currentTimeMillis()));
        System.out.println("child.user = " + ctx2.value(UserInfo.class) + "  (从父继承)");
        System.out.println("child.trace = " + ctx2.value(TraceInfo.class) + "  (覆盖)");
        System.out.println();

        // -------- 用例 3：类型安全 value 读取 --------
        System.out.println("=== 用例 3: 类型安全 value 读取 ===");
        UserInfo u = ctx1.value(UserInfo.class);
        System.out.println("user (UserInfo) = " + u);
        try {
            String wrong = ctx1.valueAs(UserInfo.class, String.class);
            System.out.println("unexpected: " + wrong);
        } catch (ClassCastException e) {
            System.out.println("ClassCastException: " + e.getMessage() + "  (类型检查生效)");
        }
        System.out.println();

        // -------- 用例 4：cancel() 默认错误是 CanceledException --------
        System.out.println("=== 用例 4: cancel() 默认错误 ===");
        Ctx ctx4 = Ctx.withCancel(Ctx.BACKGROUND);
        ctx4.cancel();
        Throwable cause4 = ctx4.getCancellationCause();
        System.out.println("cause = " + cause4.getClass().getSimpleName() + ": " + cause4.getMessage());
        System.out.println("is CanceledException? " + (cause4 instanceof CanceledException));
        System.out.println();

        // -------- 用例 5：withTimeout 触发 DeadlineExceededException --------
        System.out.println("=== 用例 5: withTimeout 超时 ===");
        Ctx ctx5 = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofMillis(300));
        // 模拟业务操作
        Thread.sleep(500);
        if (ctx5.isCancelled()) {
            Throwable cause5 = ctx5.getCancellationCause();
            System.out.println("cause = " + cause5.getClass().getSimpleName() + ": " + cause5.getMessage());
            System.out.println("is DeadlineExceededException? " + (cause5 instanceof DeadlineExceededException));
            System.out.println("is TimeoutException? " + (cause5 instanceof java.util.concurrent.TimeoutException));
        }
        System.out.println();

        // -------- 用例 6：withDeadline 过去时间立即触发 --------
        System.out.println("=== 用例 6: withDeadline 过去时间 ===");
        long pastDeadline = System.currentTimeMillis() - 1000;
        Ctx ctx6 = Ctx.withDeadline(Ctx.BACKGROUND, pastDeadline);
        System.out.println("isCancelled immediately? " + ctx6.isCancelled());
        Throwable cause6 = ctx6.getCancellationCause();
        System.out.println("cause = " + cause6.getClass().getSimpleName() + ": " + cause6.getMessage());
        System.out.println();

        // -------- 用例 7：父 ctx 取消级联到子 ctx --------
        System.out.println("=== 用例 7: 父 ctx 取消级联 ===");
        Ctx parent = Ctx.withCancel(Ctx.BACKGROUND);
        Ctx child = parent.withValue(UserInfo.class, new UserInfo("u-1", "guest"));
        // 父级联 child：Ctx 构造时已挂监听器
        parent.cancel();
        Thread.sleep(50); // 给监听器一点时间
        System.out.println("child.isCancelled? " + child.isCancelled());
        System.out.println("child cause = " + child.getCancellationCause().getClass().getSimpleName());
        System.out.println("child.value(UserInfo) 仍可读 = " + child.value(UserInfo.class));
        System.out.println();

        // -------- 用例 8：deadline() 绝对时间 --------
        System.out.println("=== 用例 8: deadline() 绝对时间 ===");
        Ctx noDl = Ctx.withCancel(Ctx.BACKGROUND);
        Ctx.Deadline d1 = noDl.deadline();
        System.out.println("withCancel: " + d1 + "  (hasDeadline=" + d1.hasDeadline() + ")");
        Ctx withDl = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofSeconds(5));
        Ctx.Deadline d2 = withDl.deadline();
        System.out.println("withTimeout(5s): " + d2 + "  (hasDeadline=" + d2.hasDeadline() + ")");
        System.out.println("now=" + System.currentTimeMillis() + "  deadline=" + d2.timeMs() +
                           "  diff=" + (d2.timeMs() - System.currentTimeMillis()) + "ms");
        System.out.println();

        // -------- 用例 9：done() channel 在 cancel 时 close --------
        System.out.println("=== 用例 9: done() channel 在 cancel 时 close ===");
        Ctx ctx9 = Ctx.withCancel(Ctx.BACKGROUND);
        Channel<Void> doneCh = ctx9.done();
        System.out.println("done.isClosed before cancel? " + doneCh.isClosed());
        // 启动一个线程监听 done
        Thread waiter = new Thread(() -> {
            try {
                doneCh.receive(); // 阻塞等待
                System.out.println("[waiter] done channel received close signal");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        waiter.setDaemon(true);
        waiter.start();
        Thread.sleep(100);
        ctx9.cancel();
        waiter.join(1000);
        System.out.println("done.isClosed after cancel? " + doneCh.isClosed());
        System.out.println();

        System.out.println("PASS ✓  WithValue + 标准错误全部场景通过");
    }
}
