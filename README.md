# chutil

> Go-style concurrency primitives for Java —— 把 Go 的 channel / context / select 搬进 Java。

`chutil` 是一个零依赖的 Java 并发工具库，把 Go 最精华的并发原语以 Java 习惯的 API 移植过来：

- **`Channel<T>`** —— 仿 Go channel，支持无缓冲直传握手、有缓冲、关闭、`for range` 消费、单向视图、nil channel
- **`Select`** —— 仿 Go `select`，多路复用任意多个 channel，**零线程**实现
- **`Ctx`** —— 仿 Go `context.Context`，支持取消、超时、截止时间、跨调用链传值
- **`ContextualSelect`** —— 仿 `select { case v := <-ch: ...; case <-ctx.Done(): ... }`，任意 case 或 context 取消即返回

## 特性

- ✅ **零线程 select**：不启任何线程，通过 channel 的预注册 waiter + 事件订阅实现多路复用等待
- ✅ **语义对齐 Go**：nil channel 永不就绪、close 后 receive 返回 `(null, false)`、buffered channel 严格 FIFO
- ✅ **类型安全的方向视图**：`sendOnly()` / `receiveOnly()`，在 API 边界约束收发权限
- ✅ **区分"零值"与"关闭"**：`receiveOrClosed()` 返回 `(value, ok)`，不再用 `null` 当哨兵
- ✅ **零依赖**：纯 JDK，无任何第三方库
- ✅ **Java 17+**：使用 `instanceof` 模式匹配等现代语法

## 快速开始

### Maven

```xml
<dependency>
    <groupId>com.example</groupId>
    <artifactId>chutil</artifactId>
    <version>0.0.1-SNAPSHOT</version>
</dependency>
```

> 目前尚未发布到 Maven Central，需先在本仓库执行 `./mvnw install` 安装到本地仓库。

## 核心 API

### Channel —— 并发通道

```java
import com.example.chutil.util.Channel;

// 无缓冲：send 与 receive 必须同时就绪，直传握手
Channel<String> ch = new Channel<>();
new Thread(() -> {
    try { ch.send("ping"); } catch (InterruptedException ignored) {}
}).start();
String msg = ch.receive(); // "ping"
```

```java
// 有缓冲 + forEach 消费（仿 Go 的 for v := range ch）
Channel<Integer> ch = new Channel<>(3);
new Thread(() -> {
    try {
        for (int i = 1; i <= 5; i++) ch.send(i);
        ch.close();
    } catch (InterruptedException ignored) {}
}).start();

boolean completed = ch.forEach(v -> {
    System.out.println(v);
    return true;              // 返回 false 提前终止
});                            // completed=true 表示消费到 close 自然结束
```

```java
// 区分"零值"与"关闭"
Channel<Integer> ch = new Channel<>(2);
ch.send(0);                    // 0 是合法值，不是"空"
ch.close();
Channel.ReceiveResult<Integer> r = ch.receiveOrClosed();
r.ok();    // true，value=0
// 下次再调：r.ok() == false，表示 channel 已关闭
```

```java
// 单向视图：把 channel 当参数传递时约束收发方向
public void consume(ReceiveOnlyChannel<Integer> in) {   // 只能 receive
    in.forEach(v -> true);
}
Channel<Integer> ch = new Channel<>(4);
ch.sendOnly().send(1);                                  // 只能 send
consume(ch.receiveOnly());
```

### Select —— 多路复用

```java
import com.example.chutil.util.Channel;
import com.example.chutil.util.Select;

Channel<String> ch1 = new Channel<>();
Channel<Integer> ch2 = new Channel<>(1);

new Thread(() -> { try { ch1.send("hello"); } catch (InterruptedException ignored) {} }).start();

Select.SelectResult<Object> r = Select.select(
    Select.SelectCase.receive(ch1),
    Select.SelectCase.receive(ch2),
    Select.SelectCase.defaultCase()
);

System.out.println(r.getIndex()); // 命中的 case 下标
System.out.println(r.getValue()); // 收到的值（receive case）
System.out.println(r.isOk());     // 区分正常值与 close 后的 (null, false)
```

- `SelectCase.send(ch, v)` —— 发送 case
- `SelectCase.receive(ch)` —— 接收 case
- `SelectCase.defaultCase()` —— 没有就绪 case 时立即返回
- 各 case 的 channel 元素类型可以不同，结果统一为 `Object`
- **nil channel 的 case 永不就绪**（与 Go 一致），可用于临时禁用某个 case

### Ctx —— 上下文（取消 / 超时 / 传值）

```java
import com.example.chutil.util.Ctx;
import java.time.Duration;

// 可取消
Ctx ctx = Ctx.withCancel(Ctx.BACKGROUND);

// 超时（自动取消）
Ctx ctx = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofSeconds(5));

// 截止时间（绝对时间戳，毫秒）
Ctx ctx = Ctx.withDeadline(Ctx.BACKGROUND, System.currentTimeMillis() + 10_000);

ctx.isCancelled();                 // 是否已取消
ctx.getCancellationCause();        // 取消原因（CanceledException / DeadlineExceededException）
ctx.done();                        // Done channel，取消时被 close（仿 ctx.Done()）
ctx.deadline();                    // (时间戳, 是否有截止时间)
ctx.awaitCancellation();           // 阻塞等待取消
```

```java
// 请求范围内传值（仿 context.WithValue；withValue 是实例方法，从当前 ctx 派生子上下文）
Ctx ctx = Ctx.BACKGROUND.withValue("userId", "u-123");
String uid = ctx.valueAs("userId", String.class);

// 类型 key 更安全
Ctx ctx2 = Ctx.BACKGROUND.withValue(MyKey.class, new MyKey(...));
MyKey k = ctx2.value(MyKey.class);
```

### ContextualSelect —— select 与 ctx.Done() 组合

```java
import com.example.chutil.util.ContextualSelect;
import com.example.chutil.util.DeadlineExceededException;
import com.example.chutil.util.CanceledException;

Ctx ctx = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofMillis(500));
Channel<String> ch = new Channel<>();

try {
    // 任何 case 触发时正常返回；context 取消时抛对应异常
    String v = ContextualSelect.selectOrThrow(ctx, Select.SelectCase.receive(ch));
} catch (DeadlineExceededException e) {
    // 超时
} catch (CanceledException e) {
    // 主动取消
}
```

低层 API 是 `selectWithContext(ctx, cases...)`：返回 `SelectResult`，`index == cases.length` 即 ctx.Done case 触发（超时/取消），通过 `ctx.getCancellationCause()` 拿到取消原因。

## API 总览

| 类型 | 方法 | 说明 |
|---|---|---|
| `Channel<T>` | `send(T)` | 阻塞发送；channel 关闭时抛 `IllegalStateException` |
| | `receive()` / `receiveOrClosed()` | 阻塞接收；后者返回 `(value, ok)` |
| | `trySend(T)` / `tryReceiveOrClosed()` | 非阻塞版本 |
| | `close()` | 关闭；幂等（与 Go 的 panic 不同，重复 close 是 no-op） |
| | `forEach(Predicate<T>)` | 仿 `for v := range ch`；返回 `boolean` 区分自然结束 / 提前终止 |
| | `sendOnly()` / `receiveOnly()` | 单向视图 |
| | `Channel.nil()` | nil channel：send/receive 永久阻塞，case 永不就绪 |
| | `on(Event, Runnable)` | 订阅 `CHANGED` / `CLOSED` 事件 |
| `Select` | `Select.select(SelectCase...)` | 多路复用，返回 `SelectResult(index, value, ok)` |
| `Ctx` | `withCancel` / `withTimeout` / `withDeadline` | 创建子上下文 |
| | `withValue` / `value` / `valueAs` | 请求范围传值 |
| | `done()` / `deadline()` / `cancel()` / `awaitCancellation()` | 取消与感知 |
| `ContextualSelect` | `selectWithContext(ctx, cases...)` | select + ctx.Done() 组合 |
| | `selectOrThrow(ctx, cases...)` | 同上，取消时抛异常 |

## 与 Go 的语义对照

| 行为 | Go | chutil |
|---|---|---|
| nil channel | send/receive 永久阻塞，select 永不就绪 | 同 ✅ |
| close 后 send | panic | 抛 `IllegalStateException` |
| 重复 close | panic | 幂等 no-op |
| close 后 receive | 立即返回零值 | 排空 buffer 后返回 `(null, false)` |
| buffered 满时 send | 阻塞 | 阻塞 ✅ |
| buffered FIFO | 先排空 buffer 再与阻塞 sender 握手 | 同 ✅ |
| select 多路复用 | 就绪 case 随机选一 | 首个就绪 case（注册顺序） |
| context 取消传播 | 自动级联 | 同 ✅ |

## 设计要点

- **零线程 select**：select 不占线程，在 channel 上预注册 waiter，通过事件订阅 + `CountDownLatch` 等待。先订阅事件、后注册 waiter，注册与订阅窗口内的交付不会丢失（避免 select 永久阻塞）。
- **防幽灵写入**：select 的 send case 把值排队到 `sendWaiters` 而非直接放入 buffer；只有真正被消费才完成，select 未选中时由清理逻辑取消，值不会残留在 buffer。
- **buffer 优先接收**：接收时先排空 buffer，再与阻塞 sender 握手（Go 的 `chanrecv` 顺序）；每腾出一个槽位就把阻塞 sender 的值搬回 buffer，sender 不会被饿死。

## 示例程序

`src/main/java/com/example/chutil/demo/` 下按场景拆分的可运行示例：

| Demo | 演示内容 |
|---|---|
| `ProducerConsumer` | 生产者-消费者基础用法 |
| `SelectExample` / `SelectRewriteDemo` | select 多路复用 |
| `ContextSelectDemo` | context + select 组合 |
| `ContextValueDeadlineDemo` | withValue / withDeadline |
| `NilChannelDemo` | nil channel 语义 |
| `CloseVsZeroValue` | 区分零值与关闭 |
| `OneWayChannelAndForEachDemo` | 单向视图 + forEach + deadline |
| `SemanticsDemo` | 边界语义：buffered FIFO / forEach 完成标志 / send-on-closed / try 唤醒 select / select 竞态 |

## 构建

```bash
./mvnw compile       # 编译
./mvnw install       # 安装到本地仓库
java -cp target/classes com.example.chutil.demo.SemanticsDemo   # 运行某个 demo
```

要求 **JDK 17+**。

## 协议

MIT License
