package com.example.messaging.kafka;

import com.example.messaging.DestinationNotFoundException;
import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.testkit.MessagingContract;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Contrato contra o Apache Kafka 4.3 (share groups, ack explícito). Lock de 2 s no grupo.
 *
 * <p>Pulados por capability: {@code orderedDelivery = false} (share groups não ordenam, os testes ordenados
 * ficam sem par ordenado) e {@code delayedRedelivery = false} (atraso no {@code nack}). O destino inexistente só
 * é coberto no sender: o share consumer assina um tópico que não existe sem erro, então o receiver usa o {@code Admin}
 * ({@link #receiverCheckAccessReportsMissingTopic}). Nenhum teste do contrato precisou ser pulado por causa de
 * records pendentes entre receives: o receiver os renova em vez de lançar.</p>
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaContractTest extends MessagingContract {

    private static final Duration LOCK = Duration.ofSeconds(2);
    private static final String GROUP = "contract-g";
    private static final String DLQ_GROUP = "contract-dlq-g";
    private static final String TOPIC = "contract";
    private static final String DLQ_TOPIC = "contract-dlq";

    private static final List<AutoCloseable> shared = new ArrayList<>();
    private static Producer<byte[], byte[]> producer;

    @BeforeAll
    static void setUp() throws Exception {
        KafkaBroker.start();
        // 1 partição: o assignor dos share groups reparte partições entre os membros, e um receiver parado com um record
        // pendente ficaria dono da partição dele (visto em unackedMessageIsRedeliveredAfterLease com 3 partições)
        KafkaBroker.topic(TOPIC, 1);
        KafkaBroker.topic(DLQ_TOPIC, 1);
        KafkaBroker.prepareGroup(GROUP, (int) LOCK.toMillis(), 25);
        KafkaBroker.prepareGroup(DLQ_GROUP, (int) LOCK.toMillis(), 25);
        producer = KafkaBroker.producer();
    }

    @AfterAll
    static void tearDown() {
        producer.close();
    }

    /** Limite de 1 MiB para o contrato exercitar {@code MessageTooLargeException}. */
    @Override
    protected MessageSender newSender() {
        return KafkaMessageSender.forTopic(producer, TOPIC, 1024 * 1024);
    }

    @Override
    protected MessageReceiver newReceiver() {
        return new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(GROUP), TOPIC, LOCK, 25,
                KafkaMessageSender.forTopic(producer, DLQ_TOPIC, 1024 * 1024));
    }

    @Override
    protected Duration lease() {
        return LOCK;
    }

    @Override
    protected MessageReceiver newDeadLetterReceiver() {
        return new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(DLQ_GROUP), DLQ_TOPIC, LOCK, 25, null);
    }

    @Override
    protected MessageSender newMissingDestinationSender() {
        return KafkaMessageSender.forTopic(producer, "nao-existe", 1024);
    }

    @Override
    protected MessageReceiver newMissingDestinationReceiver() {
        return null;
    }

    @Override
    protected Duration settle() {
        return Duration.ofSeconds(30);
    }

    @Test
    void receiverCheckAccessReportsMissingTopic() {
        try (var admin = KafkaBroker.admin();
             var receiver = new KafkaShareMessageReceiver(KafkaBroker.shareConsumer("missing-g"), "nao-existe", LOCK, 5, null)
                     .withAdmin(admin, "missing-g")) {
            assertThrows(DestinationNotFoundException.class, receiver::checkAccess);
        }
    }

    /** O broker conta as entregas no grupo: a contagem sobe a cada devolução e o receiver a informa. */
    @Test
    void deliveryCountRisesWithEachRelease() {
        String topic = KafkaBroker.topic("contract-count-" + UUID.randomUUID(), 1);
        String group = "contract-count-g-" + UUID.randomUUID();
        KafkaBroker.prepareGroup(group, (int) LOCK.toMillis(), 25);
        try (MessageSender sender = KafkaMessageSender.forTopic(producer, topic, 1024);
             MessageReceiver receiver = new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(group), topic, LOCK, 25, null)) {
            sender.send(OutgoingMessage.ofText("x"));
            ReceivedMessage first = receiver.receive(1, Duration.ofSeconds(30)).getFirst();
            assertEquals(1, first.deliveryCount().getAsInt());
            receiver.nack(first, Duration.ZERO);
            ReceivedMessage second = receiver.receive(1, Duration.ofSeconds(30)).getFirst();
            assertEquals(first.messageId(), second.messageId());
            assertEquals(2, second.deliveryCount().getAsInt());
            receiver.ack(second);
        }
    }

    /**
     * A proteção do adapter, contra o limite real do broker: grupo com limite 3; o {@code nack} da 3ª entrega vai
     * para a DLQ com o motivo, em vez de o broker arquivar o record em silêncio.
     */
    @Test
    void nackOnTheBrokersLastDeliveryLandsInTheDeadLetterTopic() {
        String topic = KafkaBroker.topic("contract-limit-" + UUID.randomUUID(), 1);
        String dlqTopic = KafkaBroker.topic("contract-limit-dlq-" + UUID.randomUUID(), 1);
        String group = "contract-limit-g-" + UUID.randomUUID();
        KafkaBroker.prepareGroup(group, (int) LOCK.toMillis(), 3);
        String dlqGroup = "contract-limit-dlq-g-" + UUID.randomUUID();
        KafkaBroker.prepareGroup(dlqGroup, (int) LOCK.toMillis(), 25);
        try (MessageSender sender = KafkaMessageSender.forTopic(producer, topic, 1024);
             MessageReceiver receiver = new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(group), topic, LOCK, 3,
                     KafkaMessageSender.forTopic(producer, dlqTopic, 1024));
             MessageReceiver dlq = new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(dlqGroup), dlqTopic, LOCK, 25, null)) {
            sender.send(OutgoingMessage.ofText("venenosa"));
            for (int attempt = 1; attempt <= 3; attempt++) {
                ReceivedMessage message = receiver.receive(1, Duration.ofSeconds(30)).getFirst();
                assertEquals(attempt, message.deliveryCount().getAsInt());
                receiver.nack(message, Duration.ZERO);
            }

            ReceivedMessage dead = dlq.receive(1, Duration.ofSeconds(30)).getFirst();
            assertEquals("venenosa", dead.bodyAsString());
            assertEquals("delivery-count-limit", dead.deadLetter().reason());
            dlq.ack(dead);
            assertTrue(receiver.receive(1, Duration.ofSeconds(3)).isEmpty());
        }
    }

    /** O limite declarado (25) maior que o do share group (3): o receiver usa o do grupo, senão a guarda nunca dispararia. */
    @Test
    void declaredLimitAboveTheGroupsIsReplacedByTheGroups() {
        String topic = KafkaBroker.topic("contract-sync-" + UUID.randomUUID(), 1);
        String group = "contract-sync-g-" + UUID.randomUUID();
        KafkaBroker.prepareGroup(group, 7000, 3);
        try (var admin = KafkaBroker.admin();
             KafkaShareMessageReceiver receiver = new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(group), topic,
                     LOCK, 25, null).withAdmin(admin, group)) {
            assertEquals(25, receiver.deliveryCountLimit());

            receiver.checkAccess();

            assertEquals(3, receiver.deliveryCountLimit());
        }
    }
}
