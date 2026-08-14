# chutil 演示说明

`ChutilShowcase` 是一个集中式演示入口，覆盖 chutil 的主要使用场景。它位于测试源码目录中，编译测试代码后可以直接运行。

## 编译和运行

在项目根目录执行：

```bash
mvn test
```

运行全部场景：

```bash
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase
```

只运行一个场景：

```bash
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase channel
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase select
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase context
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase direction
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase worker
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase nil
```

Windows 使用分号分隔 classpath；Linux 和 macOS 使用冒号：

```bash
java -cp "target/classes:target/test-classes" com.example.chutil.demo.ChutilShowcase all
```

## 场景说明

### 1. 基础 channel、缓冲和关闭

对应参数：`channel`

演示内容：

- 无缓冲 channel 中发送者和接收者的直接握手。
- 有缓冲 channel 的 FIFO 行为。
- `close()` 后先读取缓冲区，再返回关闭结果。
- `receiveOrClosed()` 如何区分正常值和 channel 关闭。

核心代码形式：

```java
Channel<Integer> channel = new Channel<>(2);
channel.send(10);
channel.close();

Channel.ReceiveResult<Integer> result = channel.receiveOrClosed();
if (result.ok()) {
    System.out.println(result.value());
}
```

### 2. select 多路等待和 default

对应参数：`select`

演示内容：

- 多个不同元素类型的 channel 参与同一个 select。
- 通过结果的 `index` 判断哪个 case 获胜。
- 通过 `defaultCase()` 实现立即返回。

```java
Select.SelectResult<Object> result = Select.select(
        Select.SelectCase.receive(textChannel),
        Select.SelectCase.receive(numberChannel),
        Select.SelectCase.defaultCase());
```

由于 Java 泛型不支持 Go 那样的协变 channel，多个类型不同的 case 会统一返回 `Object`。

### 3. context 超时取消 select

对应参数：`context`

演示内容：

- 使用 `Ctx.withTimeout()` 创建有截止时间的 context。
- `ContextualSelect.selectWithContext()` 同时等待 channel 和 context 取消。
- context 取消时，返回结果的 index 等于原始 case 数量。

```java
Ctx context = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofMillis(120));
Select.SelectResult<Object> result = ContextualSelect.selectWithContext(
        context,
        Select.SelectCase.receive(channel));

if (result.getIndex() == 1) {
    System.out.println(context.getCancellationCause());
}
```

需要把 context case 视为额外添加的 case：原代码只有一个 case 时，取消 case 的 index 就是 `1`。

### 4. 单向 channel 视图

对应参数：`direction`

演示内容：

- `sendOnly()` 返回只发送视图。
- `receiveOnly()` 返回只接收视图。
- 在 API 边界限制调用方的操作方向。

```java
Channel<String> channel = new Channel<>(3);
SendOnlyChannel<String> output = channel.sendOnly();
ReceiveOnlyChannel<String> input = channel.receiveOnly();
```

原始 `Channel` 仍然拥有完整权限，视图适合传给不同职责的业务方法。

### 5. `@ChannelWorker` 注解 worker

对应参数：`worker`

演示内容：

- 一个方法只处理一个任务对象。
- 注解处理器生成 `ChutilShowcaseWorkers`。
- 生成的启动方法负责创建 worker、接收输入、发送输出和处理取消。
- 所有 worker 结束后自动关闭输出 channel。

业务方法：

```java
@ChannelWorker(workers = 2)
WorkerResult process(Ctx context, WorkerJob job) {
    return new WorkerResult(job.value() * 10);
}
```

启动生成的适配器：

```java
WorkerHandle handle = ChutilShowcaseWorkers.startProcess(
        this, context, input, output);

handle.awaitOrThrow();
```

这是编译期生成代码，不依赖运行时反射。方法必须符合：

```text
Result method(Ctx context, Job job)
```

### 6. nil channel

对应参数：`nil`

演示内容：

- `Channel.nil()` 永远不会就绪。
- nil channel 参与 select 时不会被选中。
- `trySend()` 和 `tryReceiveOrClosed()` 会立即返回。
- nil channel 不能调用 `close()`。

nil channel 适合表示暂时禁用的 select 分支。

## 其他独立 demo

项目中还保留了按功能拆分的 demo：

| 类 | 内容 |
|---|---|
| `ProducerConsumer` | 多生产者、多消费者和关闭广播 |
| `SelectExample` | 多个 channel 的 select |
| `SelectRewriteDemo` | select 零线程等待、防幽灵写入和 nil channel |
| `ContextSelectDemo` | context 取消、超时和 channel 关闭 |
| `ContextValueDeadlineDemo` | context 传值、父子传播和 deadline |
| `CloseVsZeroValue` | 区分零值和 channel 关闭 |
| `OneWayChannelAndForEachDemo` | 单向视图、forEach 和时间预算 |
| `SemanticsDemo` | FIFO、关闭、中断和并发竞态 |

运行方式相同，例如：

```bash
java -cp "target/classes;target/test-classes" com.example.chutil.demo.SemanticsDemo
```

## 预期现象

- channel 关闭后，已经进入缓冲区的值仍然可以读取。
- select 只返回一个获胜 case，未获胜的注册会被清理。
- context 取消会唤醒正在等待的 select。
- nil channel 不会让 select 误触发。
- worker 输入结束后，输出 channel 最终会关闭。
