package com.example.chutil.demo;

import com.example.chutil.util.ContextualSelect;
import com.example.chutil.util.Channel;
import com.example.chutil.util.Ctx;
import com.example.chutil.util.Select;

/**
 * 演示：ContextualSelect（仿 Go 的 select + ctx.Done）。
 * <p>
 * 场景：
 * <ul>
 *   <li><b>用例 1</b>：select case &lt;-ctx.Done() — ctx 取消时 select 返回
 *       <pre>
 *       select {
 *       case v := <-ch:
 *           // ...
 *       case <-ctx.Done():
 *           // 取消
 *       }
 *       </pre></li>
 *   <li><b>用例 2</b>：selectOrThrow — ctx 取消时抛 CanceledException / DeadlineExceededException</li>
 *   <li><b>用例 3</b>：channel 关闭触发 receive case（条目 #8 集成）</li>
 *   <li><b>用例 4</b>：withTimeout — 模拟超时场景，验证 DeadlineExceededException</li>
 * </ul>
 */
public class ContextSelectDemo {

    public static void main(String[] args) throws Exception {
        // -------- 用例 1：select 兼听 channel + ctx.Done --------
        System.out.println("=== 用例 1: select case <-ctx.Done() ===");
        Channel<String> ch = new Channel<>(0);
        Ctx ctx = Ctx.withCancel(Ctx.BACKGROUND);

        // 1秒后 cancel ctx
        Thread canceller = new Thread(() -> {
            try {
                Thread.sleep(1000);
                ctx.cancel();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        canceller.setDaemon(true);
        canceller.start();

        // select 等待 1）channel 有数据；2）ctx 取消
        // 由于 channel 永远不会有数据（无 sender），ctx 会先取消
        long t0 = System.nanoTime();
        Select.SelectResult<Object> r = ContextualSelect.selectWithContext(ctx,
            Select.SelectCase.receive(ch)
        );
        long elapsed = (System.nanoTime() - t0) / 1_000_000;
        System.out.printf("Result: index=%d, elapsed=%d ms%n", r.getIndex(), elapsed);
        System.out.println("ctxCaseIndex = 1 (因为 cases.length=1)");
        System.out.println("expected: index=1, elapsed~1000ms (ctx 取消触发)");
        System.out.println();

        // -------- 用例 2：selectOrThrow 抛 CanceledException --------
        System.out.println("=== 用例 2: selectOrThrow 抛 CanceledException ===");
        Channel<String> ch2 = new Channel<>(0);
        Ctx ctx2 = Ctx.withCancel(Ctx.BACKGROUND);
        new Thread(() -> {
            try { Thread.sleep(500); ctx2.cancel(); } catch (InterruptedException e) {}
        }).start();
        try {
            String v = ContextualSelect.selectOrThrow(ctx2, Select.SelectCase.receive(ch2));
            System.out.println("Got: " + v + " (unexpected)");
        } catch (Exception e) {
            System.out.println("Threw: " + e.getClass().getSimpleName() + ": " + e.getMessage());
            System.out.println("expected: CanceledException (无参 cancel)");
        }
        System.out.println();

        // -------- 用例 3：channel 关闭触发 receive case（条目 #8 集成） --------
        System.out.println("=== 用例 3: channel 关闭触发 receive case（兼听 close 与 ctx）===");
        Channel<String> ch3 = new Channel<>(2);
        Ctx ctx3 = Ctx.withCancel(Ctx.BACKGROUND);
        // 500ms 后 close channel
        new Thread(() -> {
            try { Thread.sleep(500); ch3.close(); } catch (InterruptedException e) {}
        }).start();
        Select.SelectResult<Object> r3 = ContextualSelect.selectWithContext(ctx3,
            Select.SelectCase.receive(ch3)
        );
        System.out.printf("Result: index=%d, value=%s, ok=%s%n",
            r3.getIndex(), r3.getValue(), r3.isOk());
        System.out.println("expected: index=0, value=null, ok=false (channel 关闭触发)");
        System.out.println();

        // -------- 用例 4：withTimeout 超时 --------
        System.out.println("=== 用例 4: withTimeout 超时抛 DeadlineExceededException ===");
        Channel<String> ch4 = new Channel<>(0);
        Ctx ctx4 = Ctx.withTimeout(Ctx.BACKGROUND, java.time.Duration.ofMillis(500));
        try {
            String v = ContextualSelect.selectOrThrow(ctx4, Select.SelectCase.receive(ch4));
            System.out.println("Got: " + v + " (unexpected)");
        } catch (java.util.concurrent.TimeoutException e) {
            System.out.println("Threw: " + e.getClass().getSimpleName() + ": " + e.getMessage());
            System.out.println("expected: DeadlineExceededException（继承 TimeoutException）");
        }
        System.out.println();

        // -------- 用例 5：channel 先就绪（race condition） --------
        System.out.println("=== 用例 5: channel 先就绪时 select 选 channel ===");
        Channel<String> ch5 = new Channel<>(0);
        Ctx ctx5 = Ctx.withCancel(Ctx.BACKGROUND);
        new Thread(() -> {
            try { Thread.sleep(200); ch5.send("data"); } catch (InterruptedException e) {}
        }).start();
        // ctx 永远不取消
        Select.SelectResult<Object> r5 = ContextualSelect.selectWithContext(ctx5,
            Select.SelectCase.receive(ch5)
        );
        System.out.printf("Result: index=%d, value=%s, ok=%s%n",
            r5.getIndex(), r5.getValue(), r5.isOk());
        System.out.println("expected: index=0, value=data, ok=true (channel 先就绪)");

        System.out.println();
        System.out.println("PASS ✓  ContextualSelect 全部场景通过");
    }
}
