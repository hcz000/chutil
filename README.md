# chutil

Go-style channel, context and select primitives for Java 17+.

## Maven

```xml
<dependency>
    <groupId>com.github.hcz000</groupId>
    <artifactId>chutil</artifactId>
    <version>0.0.1</version>
</dependency>
```

This project is not published to Maven Central yet. Run `mvn install` to
install the current build into the local Maven repository.

## Channel

```java
Channel<String> channel = new Channel<>();

Thread sender = new Thread(() -> {
    try {
        channel.send("ping");
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
});
sender.start();

String value = channel.receive();
```

`new Channel<>(capacity)` creates a buffered channel. `send` and
`receiveOrClosed` are interruptible, `trySend` and `tryReceiveOrClosed` are
non-blocking, and `close` is idempotent. Values cannot be `null`.

```java
Channel<Integer> channel = new Channel<>(2);
channel.send(0);
channel.close();

Channel.ReceiveResult<Integer> result = channel.receiveOrClosed();
assert result.ok() && result.value() == 0;
assert !channel.receiveOrClosed().ok();
```

Use `sendOnly()` and `receiveOnly()` to expose one direction of a channel to
another API. `Channel.nil()` creates a channel that never becomes ready.

## Select

```java
Select.SelectResult<Object> result = Select.select(
        Select.SelectCase.receive(channel),
        Select.SelectCase.defaultCase());

if (result.getIndex() == 0 && result.isOk()) {
    System.out.println(result.getValue());
}
```

Cases may use channels with different element types. The result value is
therefore exposed as `Object`. A closed receive case returns `ok == false`.
Select waiters are removed when the select is interrupted or another case
wins.

## Context

```java
Ctx context = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofSeconds(5));

try {
    String value = ContextualSelect.selectOrThrow(
            context,
            Select.SelectCase.receive(channel));
} catch (DeadlineExceededException e) {
    // The context deadline won the select.
}
```

`Ctx` supports cancellation, deadlines, timeout propagation and request
values. `context.done()` returns a stable channel that is closed exactly once
when the context is cancelled.

## Channel workers

`@ChannelWorker` can generate a type-safe worker starter at compile time. The
annotated method handles one input value; the generated adapter owns the worker
threads, cancellation, error propagation and output-channel closing.

```java
final class JobService {
    @ChannelWorker(workers = 4)
    Result process(Ctx context, Job job) {
        return new Result(job.value() * 2);
    }
}

JobService service = new JobService();
WorkerHandle handle = JobServiceWorkers.startProcess(
        service, context, jobs, results);

handle.awaitOrThrow();
```

The processor accepts methods with the shape
`Result method(Ctx context, Job job)`. It generates `*Workers` source during
compilation, so incorrect method signatures fail at compile time. The output
channel is closed after all generated workers stop.

## Build and demos

```bash
mvn test
mvn install
```

Runnable demos are under `src/test/java/com/example/chutil/demo/`. After
compiling tests, for example:

```bash
java -cp "target/classes;target/test-classes" com.example.chutil.demo.SemanticsDemo
```

The complete Chinese demo guide is in
[CHUTIL_DEMO.md](CHUTIL_DEMO.md), including the `ChutilShowcase` scenarios
for channels, select, context, one-way views, annotation workers and nil
channels.

## License

Apache License 2.0. See [LICENSE](LICENSE).
