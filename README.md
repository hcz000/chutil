# chutil

`chutil` 是一个面向 Java 17+ 的轻量级并发工具库，提供接近 Go 使用体验的
`channel`、`select`、`context` 和注解式 worker 能力。

它适合用来构建生产者消费者、任务流水线、超时取消、多路事件等待等并发场景，
减少线程管理、阻塞唤醒、取消传播和输出 channel 关闭方面的重复代码。

## 项目特点

- **Channel**：支持无缓冲和有缓冲 channel、FIFO、关闭语义、非阻塞操作、nil channel。
- **Select**：同时等待多个接收或发送 case，支持 `default`，不同泛型 channel 可以混合使用。
- **Context**：支持取消、超时、截止时间、父子 context 传播和 context value。
- **单向 channel**：通过 `sendOnly()` 和 `receiveOnly()` 限制 API 的使用方向。
- **注解式 Worker**：使用 `@ChannelWorker` 自动生成 worker 启动代码，统一处理并发数、取消、异常和输出关闭。
- **并发语义测试**：包含 select claim 竞态、listener 并发、关闭、中断和 worker 回归测试。
- **中文演示文档**：提供多个独立 demo，覆盖基础 channel、select、context、方向限制、worker 和 nil channel。

## 为什么使用 chutil

Java 原生的 `Thread`、`BlockingQueue`、`Future` 和线程池可以完成并发任务，
但业务代码通常还需要额外处理以下问题：

- 多个 channel 或任务源如何同时等待；
- 超时和取消如何向下游传播；
- worker 出错后如何停止其他 worker；
- 所有 worker 结束后如何安全关闭输出 channel；
- 如何避免手写大量线程启动和收尾代码。

`chutil` 将这些行为组合成显式的并发原语，保留 Java 类型系统和异常机制，
同时借鉴 Go channel 的数据流模型。

## 环境要求

- JDK 17 或更高版本
- Maven 3.8 或更高版本

项目目前尚未发布到 Maven Central，可以直接从源码构建，或安装到本地 Maven 仓库：

```bash
mvn install
```

```xml
<dependency>
    <groupId>com.github.hcz000</groupId>
    <artifactId>chutil</artifactId>
    <version>0.0.1</version>
</dependency>
```

## 快速开始

### Channel

无缓冲 channel 需要发送方和接收方同时就绪；有缓冲 channel 会按照 FIFO 保存数据。

```java
Channel<Integer> jobs = new Channel<>(2);

Thread producer = new Thread(() -> {
    try {
        jobs.send(1);
        jobs.send(2);
        jobs.close();
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
});

producer.start();

Channel.ReceiveResult<Integer> result;
while ((result = jobs.receiveOrClosed()).ok()) {
    System.out.println("收到任务：" + result.value());
}
```

`send()` 和 `receiveOrClosed()` 支持中断，`trySend()` 和
`tryReceiveOrClosed()` 不阻塞。channel 不接受 `null`，关闭后的接收可以通过
`ReceiveResult.ok()` 区分正常值和关闭信号。

### Select

```java
Select.SelectResult<Object> result = Select.select(
        Select.SelectCase.receive(textChannel),
        Select.SelectCase.receive(numberChannel),
        Select.SelectCase.defaultCase());

if (result.getIndex() == 0 && result.isOk()) {
    System.out.println("文本事件：" + result.getValue());
} else if (result.getIndex() == 1 && result.isOk()) {
    System.out.println("数字事件：" + result.getValue());
} else {
    System.out.println("当前没有就绪事件");
}
```

一个 `select` 可以监听不同元素类型的 channel，因此结果值统一以 `Object` 返回。
关闭的 receive case 会返回 `ok == false`。

### Context 和超时

```java
Ctx context = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofSeconds(5));

try {
    String value = ContextualSelect.selectOrThrow(
            context,
            Select.SelectCase.receive(channel));
    System.out.println(value);
} catch (DeadlineExceededException e) {
    System.out.println("等待超时");
}
```

`Ctx` 支持取消、超时、截止时间、父子 context 传播和请求值。通过
`context.done()` 可以把取消信号加入 `select` 流程。

### 注解式 Channel Worker

`@ChannelWorker` 用于声明“一个输入值如何转换为一个输出值”。编译时会生成
`*Workers` 适配器，负责启动 worker、传播取消、收集异常，并在所有 worker 结束后
关闭输出 channel。

```java
final class JobService {
    @ChannelWorker(workers = 4)
    Result process(Ctx context, Job job) {
        return new Result(job.value() * 2);
    }
}

Channel<Job> jobs = new Channel<>(8);
Channel<Result> results = new Channel<>(8);
JobService service = new JobService();

WorkerHandle handle = JobServiceWorkers.startProcess(
        service,
        Ctx.BACKGROUND,
        jobs,
        results);

jobs.send(new Job(1));
jobs.close();
handle.awaitOrThrow();
```

处理方法的基本形式是：

```java
Result method(Ctx context, Job job)
```

输入、输出和方法签名不符合要求时，注解处理器会在编译阶段报告错误。

## Demo 和文档

完整演示入口是 `ChutilShowcase`，支持以下场景：

```bash
java -cp "target/classes;target/test-classes" \
    com.example.chutil.demo.ChutilShowcase all
```

Windows 使用分号分隔 classpath；Linux 和 macOS 使用冒号：

```bash
java -cp "target/classes:target/test-classes" \
    com.example.chutil.demo.ChutilShowcase all
```

也可以只运行一个场景：

```bash
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase channel
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase select
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase context
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase direction
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase worker
java -cp "target/classes;target/test-classes" com.example.chutil.demo.ChutilShowcase nil
```

- [中文 Demo 使用说明](CHUTIL_DEMO.md)
- [Java、注解 Java 与 Go 并发写法对比](CONCURRENCY_COMPARISON.md)

## 构建和测试

```bash
mvn test
mvn install
```

测试覆盖 channel 基础语义、select 竞态、context 取消、listener 并发和注解 worker。

## 项目状态

项目当前处于持续完善阶段，核心 channel、select、context 和注解 worker 已有可运行
实现及回归测试。使用到关键业务时，建议先运行完整测试，并结合自身负载补充压力测试。

## License

Apache License 2.0，详见 [LICENSE](LICENSE)。
