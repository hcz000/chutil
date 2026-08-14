package com.example.chutil.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ChannelWorkerRegressionTest {

    @Test
    void annotationProcessorGeneratesTypedWorkerAdapter() throws Exception {
        Channel<WorkerJob> input = new Channel<>(4);
        Channel<WorkerResult> output = new Channel<>(4);
        Ctx parent = Ctx.withCancel(Ctx.BACKGROUND);
        AnnotatedWorkerFixture fixture = new AnnotatedWorkerFixture();

        WorkerHandle handle = AnnotatedWorkerFixtureWorkers.startProcess(
                fixture, parent, input, output);
        input.send(new WorkerJob(20));
        input.send(new WorkerJob(22));
        input.close();

        int first = output.receive().value();
        int second = output.receive().value();
        assertEquals(84, first + second);
        assertNull(output.receive());
        handle.awaitOrThrow();
        assertEquals(2, fixture.processed.get());
    }

    @Test
    void workerHandleCancellationStopsBlockedWorkers() throws Exception {
        Channel<WorkerJob> input = new Channel<>();
        Channel<WorkerResult> output = new Channel<>();
        WorkerHandle handle = AnnotatedWorkerFixtureWorkers.startProcess(
                new AnnotatedWorkerFixture(),
                Ctx.BACKGROUND,
                input,
                output);

        handle.cancel();

        assertTrue(handle.await(1, TimeUnit.SECONDS));
        assertNull(handle.failure());
    }
}

final class AnnotatedWorkerFixture {
    final AtomicInteger processed = new AtomicInteger();

    @ChannelWorker(input = "jobs", output = "results", workers = 2)
    WorkerResult process(Ctx context, WorkerJob job) {
        processed.incrementAndGet();
        return new WorkerResult(job.value() * 2);
    }
}

record WorkerJob(int value) {}

record WorkerResult(int value) {}
