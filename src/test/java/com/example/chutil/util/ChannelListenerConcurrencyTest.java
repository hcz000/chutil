package com.example.chutil.util;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ChannelListenerConcurrencyTest {

    @Test
    void changedListenerMustNotHoldChannelLock() throws Exception {
        Channel<Integer> channel = new Channel<>(1);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        CountDownLatch releaseListener = new CountDownLatch(1);
        CountDownLatch senderDone = new CountDownLatch(1);
        CountDownLatch receiverDone = new CountDownLatch(1);
        AtomicBoolean blockListener = new AtomicBoolean(true);
        AtomicBoolean received = new AtomicBoolean();

        channel.on(Channel.Event.CHANGED, () -> {
            if (!blockListener.compareAndSet(true, false)) {
                return;
            }
            listenerEntered.countDown();
            try {
                releaseListener.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        Thread sender = new Thread(() -> {
            try {
                assertTrue(channel.trySend(1));
            } finally {
                senderDone.countDown();
            }
        });
        sender.start();

        assertTrue(listenerEntered.await(1, TimeUnit.SECONDS), "listener 未进入阻塞点");

        Thread receiver = new Thread(() -> {
            try {
                received.set(channel.tryReceiveOrClosed().ok());
            } finally {
                receiverDone.countDown();
            }
        });
        receiver.start();

        boolean receivedWhileListenerBlocked = receiverDone.await(500, TimeUnit.MILLISECONDS);
        releaseListener.countDown();

        assertTrue(senderDone.await(1, TimeUnit.SECONDS));
        assertTrue(receiverDone.await(1, TimeUnit.SECONDS));
        sender.join(1000);
        receiver.join(1000);
        assertTrue(receivedWhileListenerBlocked, "listener 阻塞时不应阻塞后续 channel 操作");
        assertTrue(received.get());
    }
}
