package com.example.chutil.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class ConcurrencyRegressionTest {

    @Test
    void interruptedSendDoesNotResurrectValue() throws Exception {
        Channel<Integer> channel = new Channel<>(1);
        channel.send(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread sender = new Thread(() -> {
            try {
                channel.send(2);
            } catch (Throwable t) {
                failure.set(t);
            }
        });

        sender.start();
        awaitWaiting(sender);
        sender.interrupt();
        sender.join(1000);

        assertFalse(sender.isAlive());
        assertInstanceOf(InterruptedException.class, failure.get());
        assertEquals(1, channel.receive());
        assertFalse(channel.tryReceiveOrClosed().ok());
    }

    @Test
    void interruptedReceiveDoesNotConsumeLaterSend() throws Exception {
        Channel<Integer> channel = new Channel<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread receiver = new Thread(() -> {
            try {
                channel.receive();
            } catch (Throwable t) {
                failure.set(t);
            }
        });

        receiver.start();
        awaitWaiting(receiver);
        receiver.interrupt();
        receiver.join(1000);

        assertFalse(receiver.isAlive());
        assertInstanceOf(InterruptedException.class, failure.get());
        assertFalse(channel.trySend(1));
        assertFalse(channel.tryReceiveOrClosed().ok());
    }

    @Test
    void closeNotifiesListenersOnlyOnce() {
        Channel<Integer> channel = new Channel<>();
        AtomicInteger closedEvents = new AtomicInteger();
        channel.on(Channel.Event.CLOSED, closedEvents::incrementAndGet);

        channel.close();
        channel.close();

        assertEquals(1, closedEvents.get());
    }

    @Test
    void selectReceiversAreWokenBySelectSender() throws Exception {
        Channel<String> channel = new Channel<>();
        AtomicReference<Select.SelectResult<Object>> firstResult = new AtomicReference<>();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        CountDownLatch firstDone = new CountDownLatch(1);
        Thread first = new Thread(() -> {
            try {
                firstResult.set(Select.select(Select.SelectCase.receive(channel)));
            } catch (Throwable t) {
                firstFailure.set(t);
            } finally {
                firstDone.countDown();
            }
        });

        first.start();
        try {
            awaitWaiting(first);
            Select.SelectResult<Object> second =
                    Select.select(Select.SelectCase.send(channel, "value"));

            assertEquals(0, second.getIndex());
            assertTrue(second.isOk());
            assertTrue(firstDone.await(1, TimeUnit.SECONDS));
            assertNull(firstFailure.get());
            assertNotNull(firstResult.get());
            assertEquals("value", firstResult.get().getValue());
            assertTrue(firstResult.get().isOk());
        } finally {
            if (first.isAlive()) {
                first.interrupt();
                first.join(1000);
            }
        }
    }

    @Test
    void bufferedSendSelectCommitsAfterWinning() throws Exception {
        Channel<Integer> channel = new Channel<>(1);

        Select.SelectResult<Object> result =
                Select.select(Select.SelectCase.send(channel, 7));

        assertEquals(0, result.getIndex());
        assertTrue(result.isOk());
        assertEquals(7, channel.receive());
    }

    @Test
    void contextualSelectHonorsDefaultCase() throws Exception {
        Ctx context = Ctx.withCancel(Ctx.BACKGROUND);
        Select.SelectResult<Object> result = ContextualSelect.selectWithContext(
                context,
                Select.SelectCase.receive(new Channel<>()),
                Select.SelectCase.defaultCase());

        assertEquals(1, result.getIndex());
        assertFalse(result.isOk());
    }

    @Test
    void childCancellationKeepsEffectiveEarlierDeadline() throws Exception {
        Ctx parent = Ctx.withTimeout(Ctx.BACKGROUND, Duration.ofMillis(80));
        Ctx child = Ctx.withTimeout(parent, Duration.ofSeconds(5));

        assertTrue(child.deadline().hasDeadline());
        assertTrue(child.deadline().timeMs() <= parent.deadline().timeMs());
        child.awaitCancellation();
        assertTrue(child.isCancelled());
    }

    private static void awaitWaiting(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (thread.getState() != Thread.State.WAITING
                && thread.getState() != Thread.State.TIMED_WAITING
                && System.nanoTime() < deadline) {
            Thread.yield();
        }
        assertTrue(thread.getState() == Thread.State.WAITING
                || thread.getState() == Thread.State.TIMED_WAITING,
                "worker did not reach a blocking wait");
    }
}
