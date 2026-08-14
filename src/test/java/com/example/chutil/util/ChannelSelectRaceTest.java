package com.example.chutil.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * 验证 select waiter 与普通 channel 操作交错时的 claim 语义。
 *
 * <p>测试直接使用包级可见的 Waiter，能够稳定构造生产环境中很难靠 sleep 复现的交错窗口。
 */
class ChannelSelectRaceTest {

    @Test
    void receiverMustNotConsumeSenderThatLostSelectClaim() {
        Channel<Integer> channel = new Channel<>();

        Channel.Waiter<Integer> sender = new Channel.Waiter<>();
        sender.value = 42;
        sender.selectActive = () -> true;
        sender.selectClaim = () -> false;
        channel.registerSender(sender);

        Channel.Waiter<Integer> receiver = new Channel.Waiter<>();
        receiver.selectClaim = () -> true;

        channel.registerReceiver(receiver);

        assertFalse(receiver.ready, "接收方不应消费已经失去 select 的发送方");
        assertTrue(sender.cancelled, "失去 select 的发送方应从等待队列移除");
    }

    @Test
    void senderMustRemainMatchableWhenFirstReceiverLostSelectClaim() {
        Channel<Integer> channel = new Channel<>();

        Channel.Waiter<Integer> losingReceiver = new Channel.Waiter<>();
        losingReceiver.selectActive = () -> true;
        losingReceiver.selectClaim = () -> false;
        channel.registerReceiver(losingReceiver);

        AtomicBoolean senderClaimed = new AtomicBoolean();
        AtomicInteger commits = new AtomicInteger();
        CountDownLatch committed = new CountDownLatch(1);

        Channel.Waiter<Integer> sender = new Channel.Waiter<>();
        sender.value = 7;
        sender.selectActive = () -> !senderClaimed.get();
        sender.selectClaim = () -> {
            senderClaimed.set(true);
            return true;
        };
        sender.selectCommit = () -> {
            commits.incrementAndGet();
            committed.countDown();
        };

        channel.registerSender(sender);

        Channel.Waiter<Integer> realReceiver = new Channel.Waiter<>();
        channel.registerReceiver(realReceiver);

        assertTrue(realReceiver.ready, "发送方应能继续匹配后续真正的接收方");
        assertEquals(7, realReceiver.value);
        assertTrue(senderClaimed.get(), "发送方应在找到真正接收方后才 claim");
        assertTrue(committed.getCount() == 0, "发送方 select 应完成提交");
        assertEquals(1, commits.get());
        assertFalse(sender.cancelled, "发送方不应被错误取消");
    }
}
