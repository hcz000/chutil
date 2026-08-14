# 并发写法对比

本文用同一个场景对比三种写法：多个 worker 从 `jobs` 接收任务，处理后把结果写入 `results`，并且在 `Ctx` 取消时停止。

## 1. 当前项目的 Java 写法

当前项目已经提供 `Channel`、`Select`、`Ctx` 和 `ContextualSelect`。业务代码需要显式处理 select 结果、取消和线程池。

```java
void worker(
        Ctx ctx,
        Channel<Job> jobs,
        Channel<Result> results) {

    try {
        while (true) {
            Select.SelectResult<Object> input =
                    ContextualSelect.selectWithContext(
                            ctx,
                            Select.SelectCase.receive(jobs));

            // cases 只有一个时，index == 1 表示 ctx.Done() 被触发。
            if (input.getIndex() == 1 || !input.isOk()) {
                return;
            }

            Job job = (Job) input.getValue();
            Result result = process(job);

            Select.SelectResult<Object> output =
                    ContextualSelect.selectWithContext(
                            ctx,
                            Select.SelectCase.send(results, result));

            if (output.getIndex() == 1) {
                return;
            }
        }
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
}
```

启动 worker 也需要手动管理线程池：

```
ExecutorService pool = Executors.newFixedThreadPool(4);

for (int i = 0; i < 4; i++) {
    pool.submit(() -> worker(ctx, jobs, results));
}
```

这种写法的优点是执行过程完全显式，缺点是业务代码混入了并发控制代码。

## 2. 已实现的注解写法

注解层的目标是让业务方法只处理一个任务。线程池、接收循环、发送结果、取消、中断和异常清理由生成代码完成。

```java
@ChannelWorker(
        input = "jobs",
        output = "results",
        workers = 4)
Result process(Ctx ctx, Job job) {
    return doBusiness(job);
}
```

处理器会生成一个类型安全的 companion class。假设业务类名为 `JobService`、方法名为 `process`，生成类会叫 `JobServiceWorkers`，启动代码是：

```java
WorkerHandle handle = JobServiceWorkers.startProcess(
        this, ctx, jobs, results);
```

注解处理器大致会生成下面的逻辑：

```
for (int i = 0; i < 4; i++) {
    executor.submit(() -> {
        try {
            while (true) {
                Job job = receiveWithContext(ctx, jobs);
                if (job == null) {
                    return;
                }

                Result result = target.process(ctx, job);
                sendWithContext(ctx, results, result);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable failure) {
            handle.fail(failure);
        }
    });
}
```

`@ChannelWorker`、`WorkerHandle`、`Workers` 和编译期注解处理器已经加入项目。生成的适配类最终调用泛型的 `Workers.start(...)`，不依赖运行时反射。worker 全部结束后，`WorkerHandle` 会关闭它拥有的输出 channel；因此消费者可以通过接收关闭信号结束。

## 3. Go 写法

Go 原生支持 goroutine、channel 和 `select`，所以业务代码和并发结构结合得更紧密：

```go
func worker(
    ctx context.Context,
    jobs <-chan Job,
    results chan<- Result,
) {
    for {
        select {
        case <-ctx.Done():
            return

        case job, ok := <-jobs:
            if !ok {
                return
            }

            result := process(job)

            select {
            case results <- result:
            case <-ctx.Done():
                return
            }
        }
    }
}
```

启动多个 worker：

```go
for i := 0; i < 4; i++ {
    go worker(ctx, jobs, results)
}
```

## 4. 三种写法的定位

| 写法 | 并发控制 | 业务代码量 | 类型安全 | 适合场景 |
|---|---|---:|---|---|
| 当前 Java | 手动调用 `Channel`、`Select`、`ExecutorService` | 较多 | 中等，`Select` 结果是 `Object` | 底层库、复杂流程、需要完全控制 |
| 注解 Java | 注解处理器生成 worker 和取消逻辑 | 较少 | 可通过处理器校验 | 常规任务处理、流水线、服务代码 |
| Go | 语言原生支持 goroutine/channel/select | 较少 | 编译器支持 channel 方向 | Go 服务和并发程序 |

## 5. 推荐演进方向

建议保留当前 API 作为底层能力，再增加一个可选的上层模块：

```text
chutil-core
    Channel / Select / Ctx

chutil-worker
    WorkerHandle / TaskScope / Workers

chutil-processor
    @ChannelWorker / @Receive / @Send
```

这样不使用注解的用户不会引入额外复杂度，使用注解的用户可以获得接近 Go 的任务处理体验。
