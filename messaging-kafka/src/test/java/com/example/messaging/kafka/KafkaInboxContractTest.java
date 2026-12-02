package com.example.messaging.kafka;

import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.inbox.RetryQueue;
import com.example.messaging.inbox.contract.InboxContract;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.List;

/**
 * Contrato da inbox (F3) no Apache Kafka 4.3: tópicos {@code inbox-*} e um share group por tópico. Os grupos de DLQ e
 * {@code failed} têm {@code delivery-count-limit} 25 (o máximo do broker) e o principal 5, como o README manda. Sem atraso no nack
 * ({@code broker-delay} pulado). {@code nativeDeliveryLimit} é nulo: o limite do broker (arquivar em silêncio) não
 * vale aqui, o adapter o substitui por dead letter, coberto em {@code KafkaContractTest}. Pulado sem Docker.
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaInboxContractTest extends InboxContract {

    private static final Duration LOCK = Duration.ofSeconds(5);
    private static Producer<byte[], byte[]> producer;

    @BeforeAll
    static void topics() throws Exception {
        KafkaBroker.start();
        for (String name : List.of("main", "failed", "dlq", "retry")) {
            KafkaBroker.topic("inbox-" + name, 1);
            KafkaBroker.prepareGroup("inbox-" + name + "-g", (int) LOCK.toMillis(), name.equals("main") ? 5 : 25);
        }
        producer = KafkaBroker.producer();
    }

    @AfterAll
    static void close() {
        producer.close();
    }

    private static MessageSender sender(String name) {
        return KafkaMessageSender.forTopic(producer, "inbox-" + name, KafkaMessageSender.DEFAULT_MAX_MESSAGE_BYTES);
    }

    private static MessageReceiver receiver(String name) {
        return new KafkaShareMessageReceiver(KafkaBroker.shareConsumer("inbox-" + name + "-g"), "inbox-" + name, LOCK,
                25, null);
    }

    @Override
    protected MessageSender newSender() {
        return sender("main");
    }

    @Override
    protected MessageReceiver newReceiver() {
        return new KafkaShareMessageReceiver(KafkaBroker.shareConsumer("inbox-main-g"), "inbox-main", LOCK, 5, sender("dlq"));
    }

    @Override
    protected MessageSender failedSender() {
        return sender("failed");
    }

    @Override
    protected MessageReceiver failedReceiver() {
        return receiver("failed");
    }

    @Override
    protected MessageSender deadLetterSender() {
        return sender("dlq");
    }

    @Override
    protected MessageReceiver deadLetterReceiver() {
        return receiver("dlq");
    }

    @Override
    protected Duration lease() {
        return LOCK;
    }

    @Override
    protected List<RetryQueue> retryQueues() {
        return List.of(new RetryQueue(lease(), sender("retry")));
    }

    @Override
    protected MessageReceiver retryQueueReceiver() {
        return receiver("retry");
    }

    @Override
    protected Duration settle() {
        return Duration.ofSeconds(60);
    }
}
