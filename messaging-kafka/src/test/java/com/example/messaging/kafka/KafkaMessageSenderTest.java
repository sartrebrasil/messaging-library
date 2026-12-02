package com.example.messaging.kafka;

import com.example.messaging.BatchSendResult;
import com.example.messaging.MessageTooLargeException;
import com.example.messaging.MessagingException;
import com.example.messaging.OutgoingMessage;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaMessageSenderTest {

    private static MockProducer<byte[], byte[]> producer(boolean autoComplete) {
        // sempre a partição 0, para o messageId ser previsível
        Partitioner partitionZero = new Partitioner() {
            @Override
            public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
                return 0;
            }

            @Override
            public void close() {
            }

            @Override
            public void configure(Map<String, ?> configs) {
            }
        };
        return new MockProducer<>(autoComplete, partitionZero, new ByteArraySerializer(), new ByteArraySerializer());
    }

    @Test
    void sendReturnsMessageIdOfTopicPartitionOffset() {
        MockProducer<byte[], byte[]> producer = producer(true);
        var sender = KafkaMessageSender.forTopic(producer, "pedidos", 1024);

        String first = sender.send(OutgoingMessage.ofText("a")).messageId();
        String second = sender.send(OutgoingMessage.ofText("b")).messageId();

        assertEquals("pedidos-0-0", first);
        assertEquals("pedidos-0-1", second);
        assertEquals(2, producer.history().size());
    }

    @Test
    void tooLargeMessageIsRejectedBeforeSending() {
        MockProducer<byte[], byte[]> producer = producer(true);
        var sender = KafkaMessageSender.forTopic(producer, "pedidos", 100);

        assertThrows(MessageTooLargeException.class, () -> sender.send(OutgoingMessage.ofText("x".repeat(500))));
        assertTrue(producer.history().isEmpty());
    }

    @Test
    void sendAllReportsTooLargeAtItsPosition() {
        MockProducer<byte[], byte[]> producer = producer(true);
        var sender = KafkaMessageSender.forTopic(producer, "pedidos", 100);

        BatchSendResult result = sender.sendAll(List.of(
                OutgoingMessage.ofText("a"), OutgoingMessage.ofText("x".repeat(500)), OutgoingMessage.ofText("c")));

        assertEquals(2, producer.history().size());
        assertEquals(java.util.Set.of(0, 2), result.sent().keySet());
        assertEquals(java.util.Set.of(1), result.failures().keySet());
        assertInstanceOf(MessageTooLargeException.class, result.failures().get(1));
    }

    @Test
    void sendAllReportsBrokerFailureAtItsPosition() {
        MockProducer<byte[], byte[]> producer = producer(false);
        var sender = KafkaMessageSender.forTopic(producer, "pedidos", 1024).withSendTimeout(Duration.ofSeconds(5));
        Thread completer = Thread.ofPlatform().start(() -> {
            // completa o 1º e falha o 2º, na ordem em que chegaram
            while (producer.history().size() < 2) {
                Thread.onSpinWait();
            }
            producer.completeNext();
            producer.errorNext(new org.apache.kafka.common.errors.UnknownTopicOrPartitionException("x"));
        });

        BatchSendResult result = sender.sendAll(List.of(OutgoingMessage.ofText("a"), OutgoingMessage.ofText("b")));

        assertEquals(java.util.Set.of(0), result.sent().keySet());
        assertInstanceOf(com.example.messaging.DestinationNotFoundException.class, result.failures().get(1));
        completer.interrupt();
    }

    @Test
    void sendTimeoutBecomesMessagingException() {
        MockProducer<byte[], byte[]> producer = producer(false); // ninguém completa o envio
        var sender = KafkaMessageSender.forTopic(producer, "pedidos", 1024).withSendTimeout(Duration.ofMillis(100));

        MessagingException e = assertThrows(MessagingException.class, () -> sender.send(OutgoingMessage.ofText("a")));

        assertTrue(e.retryable());
        assertInstanceOf(java.util.concurrent.TimeoutException.class, e.getCause());
    }

    @Test
    void closeDoesNotCloseTheProducer() {
        MockProducer<byte[], byte[]> producer = producer(true);
        KafkaMessageSender.forTopic(producer, "pedidos", 1024).close();
        assertFalse(producer.closed());
    }

    @Test
    void capabilitiesDeclareNoOrderingNoDeduplication() {
        var caps = KafkaMessageSender.forTopic(producer(true), "pedidos", 1024).capabilities();
        assertEquals(1024, caps.maxMessageBytes());
        assertFalse(caps.orderedDelivery());
        assertFalse(caps.publisherDeduplication());
        assertSame(Duration.ZERO, caps.maxRedeliveryDelay());
    }

    @Test
    void closedSenderRejectsUse() {
        var sender = KafkaMessageSender.forTopic(producer(true), "pedidos", 1024);
        sender.close();
        assertThrows(IllegalStateException.class, () -> sender.send(OutgoingMessage.ofText("x")));
        assertThrows(IllegalStateException.class, () -> sender.sendAll(List.of(OutgoingMessage.ofText("x"))));
        assertThrows(IllegalStateException.class, sender::checkAccess);
    }
}
