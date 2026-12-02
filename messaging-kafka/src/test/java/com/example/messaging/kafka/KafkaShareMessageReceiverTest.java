package com.example.messaging.kafka;

import com.example.messaging.BatchSendResult;
import com.example.messaging.Capabilities;
import com.example.messaging.LeaseExpiredException;
import com.example.messaging.MessageSender;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.SendResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaShareMessageReceiverTest {

    static final Duration LOCK = Duration.ofSeconds(30);

    /** Relógio manual, compartilhado pelo receiver e pelo consumer falso. */
    static final class Clock implements InstantSource {
        private volatile Instant now = Instant.parse("2026-12-02T10:00:00Z");

        @Override
        public Instant instant() {
            return now;
        }

        void advance(Duration d) {
            now = now.plus(d);
        }
    }

    static final class RecordingSender implements MessageSender {
        final List<OutgoingMessage> sent = new ArrayList<>();

        @Override
        public SendResult send(OutgoingMessage message) {
            sent.add(message);
            return new SendResult("dlq-" + sent.size());
        }

        @Override
        public BatchSendResult sendAll(List<OutgoingMessage> messages) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void checkAccess() {
        }

        @Override
        public Capabilities capabilities() {
            return new Capabilities(1024, 1, false, Duration.ZERO, false, false, false, false);
        }

        @Override
        public void close() {
        }
    }

    Clock clock;
    FakeShareConsumer consumer;
    RecordingSender dlq;
    KafkaShareMessageReceiver receiver;

    @BeforeEach
    void setUp() {
        clock = new Clock();
        consumer = new FakeShareConsumer("t", LOCK, clock);
        dlq = new RecordingSender();
        receiver = new KafkaShareMessageReceiver(consumer, "t", LOCK, 5, dlq, clock);
    }

    private List<ReceivedMessage> receive() {
        return receiver.receive(10, Duration.ofMillis(200));
    }

    @Test
    void receiveMapsRecords() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        assertEquals("a", m.bodyAsString());
        assertEquals("t-0-0", m.messageId());
        assertEquals(1, m.deliveryCount().getAsInt());
        assertEquals(clock.instant().plus(LOCK), m.leaseExpiresAt());
    }

    @Test
    void ackSendsAccept() {
        consumer.add("a");
        receiver.ack(receive().getFirst());
        assertEquals(List.of("ACCEPT:0"), consumer.actions);
        assertTrue(receive().isEmpty());
    }

    @Test
    void nackSendsRelease() {
        consumer.add("a");
        receiver.nack(receive().getFirst(), Duration.ZERO);
        assertEquals(List.of("RELEASE:0"), consumer.actions);
        assertEquals(2, receive().getFirst().deliveryCount().getAsInt());
    }

    @Test
    void nackWithDelayIsRejected() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        assertThrows(IllegalArgumentException.class, () -> receiver.nack(m, Duration.ofSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> receiver.nack(m, Duration.ofSeconds(-1)));
    }

    @Test
    void extendLeaseSendsRenewAndMessageStillAcks() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        clock.advance(Duration.ofSeconds(20));
        receiver.extendLease(m, LOCK);
        // sem nenhum receive no meio: o record renovado precisa voltar a aceitar ack
        receiver.ack(m);
        assertEquals(List.of("RENEW:0", "ACCEPT:0"), consumer.actions);
        // o lock foi renovado a partir de agora, então o ack vale depois do lease original
        // (checado abaixo: 20 s + 20 s > 30 s)
    }

    @Test
    void ackAfterRenewalWorksPastTheOriginalLease() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        clock.advance(Duration.ofSeconds(20));
        receiver.extendLease(m, LOCK);
        clock.advance(Duration.ofSeconds(20));
        receiver.ack(m);
        assertEquals("ACCEPT:0", consumer.actions.getLast());
    }

    @Test
    void ackAfterLeaseExpiredFails() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        clock.advance(LOCK.plusSeconds(1));
        assertThrows(LeaseExpiredException.class, () -> receiver.ack(m));
    }

    @Test
    void deadLetterCopiesAndAccepts() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        receiver.deadLetter(m, "poison");
        assertEquals(1, dlq.sent.size());
        assertEquals("poison", dlq.sent.getFirst().deadLetter().reason());
        assertEquals("t-0-0", dlq.sent.getFirst().deadLetter().originalMessageId());
        assertEquals(List.of("ACCEPT:0"), consumer.actions);
    }

    @Test
    void deadLetterWithoutSenderIsUnsupported() {
        var plain = new KafkaShareMessageReceiver(consumer, "t", LOCK, 5, null, clock);
        consumer.add("a");
        ReceivedMessage m = plain.receive(10, Duration.ofMillis(200)).getFirst();
        assertThrows(UnsupportedOperationException.class, () -> plain.deadLetter(m, "x"));
    }

    @Test
    void receiveWithHeldMessageRenewsInsteadOfFailing() {
        consumer.add("a");
        ReceivedMessage first = receive().getFirst();
        consumer.add("b");
        List<ReceivedMessage> second = receive();
        assertEquals(1, second.size());
        assertEquals("b", second.getFirst().bodyAsString());
        assertTrue(consumer.actions.contains("RENEW:0"));
        receiver.ack(first);
        receiver.ack(second.getFirst());
    }

    @Test
    void recordsPolledWhileRenewingAreBufferedAndDelivered() {
        consumer.add("a");
        ReceivedMessage first = receive().getFirst();
        consumer.add("b");
        receiver.extendLease(first, LOCK); // o poll que devolve o renovado traz "b" junto
        List<ReceivedMessage> next = receive();
        assertEquals("b", next.getFirst().bodyAsString());
        receiver.ack(first);
        receiver.ack(next.getFirst());
    }

    @Test
    void expiredHeldMessageIsReleasedBeforeNextPoll() {
        consumer.add("a");
        receive();
        clock.advance(LOCK.plusSeconds(1));
        List<ReceivedMessage> again = receive();
        assertEquals(1, again.size());
        assertEquals(2, again.getFirst().deliveryCount().getAsInt());
        assertTrue(consumer.actions.contains("RELEASE:0"));
    }

    @Test
    void ackAllCommitsOnce() {
        consumer.add("a");
        consumer.add("b");
        consumer.add("c");
        List<ReceivedMessage> three = receive();
        int before = consumer.commits;
        assertTrue(receiver.ackAll(three).isSuccess());
        assertEquals(before + 1, consumer.commits);
        assertEquals(3, consumer.actions.stream().filter(a -> a.startsWith("ACCEPT")).count());
    }

    @Test
    void ackAllReportsExpiredMessages() {
        consumer.add("a");
        List<ReceivedMessage> one = receive();
        clock.advance(LOCK.plusSeconds(1));
        var result = receiver.ackAll(one);
        assertFalse(result.isSuccess());
        assertTrue(result.failures().get("t-0-0") instanceof LeaseExpiredException);
    }

    @Test
    void ackFromAnotherThreadDuringReceiveIsSent() throws Exception {
        consumer.add("a");
        ReceivedMessage held = receive().getFirst();
        CountDownLatch inPoll = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        consumer.onPoll = () -> {
            inPoll.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        CompletableFuture<List<ReceivedMessage>> blocked = CompletableFuture.supplyAsync(this::receive);
        assertTrue(inPoll.await(5, TimeUnit.SECONDS));
        consumer.onPoll = () -> { };
        CompletableFuture<Void> ack = CompletableFuture.runAsync(() -> receiver.ack(held));
        Thread.sleep(100);
        assertFalse(ack.isDone(), "o ack espera o lock do receiver, não corre junto do poll");
        release.countDown();
        ack.get(5, TimeUnit.SECONDS);
        blocked.get(5, TimeUnit.SECONDS);
        assertEquals("ACCEPT:0", consumer.actions.getLast());
    }

    @Test
    void ackAfterCloseOfConsumerFailsWithLeaseExpired() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        consumer.closeFromOutside();
        assertThrows(LeaseExpiredException.class, () -> receiver.ack(m));
    }

    @Test
    void closedReceiverRejectsUse() {
        receiver.close();
        assertThrows(IllegalStateException.class, () -> receiver.receive(1, Duration.ZERO));
    }

    @Test
    void messageFromAnotherReceiverIsRejected() {
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        var other = new KafkaShareMessageReceiver(new FakeShareConsumer("t", LOCK, clock), "t", LOCK, 5, null, clock);
        assertThrows(IllegalArgumentException.class, () -> other.ack(m));
    }

    @Test
    void implicitAcknowledgementModeIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> KafkaShareMessageReceiver.consumerConfig(Map.of("share.acknowledgement.mode", "implicit")));
        assertEquals("explicit", KafkaShareMessageReceiver.consumerConfig(Map.of()).get("share.acknowledgement.mode"));
        assertEquals("explicit", KafkaShareMessageReceiver.consumerConfig(
                Map.of("share.acknowledgement.mode", "explicit")).get("share.acknowledgement.mode"));
    }

    @Test
    void capabilitiesMatchGlobalConstraints() {
        Capabilities c = receiver.capabilities();
        assertFalse(c.delayedRedelivery());
        assertEquals(Duration.ZERO, c.maxRedeliveryDelay());
        assertFalse(c.nativeDeadLetter());
        assertFalse(c.orderedDelivery());
        assertFalse(c.publisherDeduplication());
        assertTrue(c.reportsLeaseExpiredOnAck());
        assertTrue(receiver.batchesAck());
        assertEquals(5, receiver.deliveryCountLimit());
    }

    private KafkaShareMessageReceiver receiverWithLimit(int limit, MessageSender sender) {
        return new KafkaShareMessageReceiver(consumer, "t", LOCK, limit, sender, clock);
    }

    @Test
    void nackOnLastDeliveryGoesToDeadLetterWithReason() {
        var limited = receiverWithLimit(2, dlq);
        consumer.add("a");
        limited.nack(limited.receive(10, Duration.ofMillis(200)).getFirst(), Duration.ZERO);
        ReceivedMessage last = limited.receive(10, Duration.ofMillis(200)).getFirst();
        assertEquals(2, last.deliveryCount().getAsInt());

        limited.nack(last, Duration.ZERO);

        assertEquals(1, dlq.sent.size());
        assertEquals("delivery-count-limit", dlq.sent.getFirst().deadLetter().reason());
        assertEquals("ACCEPT:0", consumer.actions.getLast());
        assertTrue(limited.receive(10, Duration.ofMillis(100)).isEmpty());
    }

    @Test
    void nackBeforeLastDeliveryReleases() {
        var limited = receiverWithLimit(3, dlq);
        consumer.add("a");
        limited.nack(limited.receive(10, Duration.ofMillis(200)).getFirst(), Duration.ZERO);
        assertEquals(List.of("RELEASE:0"), consumer.actions);
        assertTrue(dlq.sent.isEmpty());
    }

    @Test
    void nackOnLastDeliveryWithoutDeadLetterSenderReleases() {
        var limited = receiverWithLimit(1, null);
        consumer.add("a");
        ReceivedMessage last = limited.receive(10, Duration.ofMillis(200)).getFirst();

        limited.nack(last, Duration.ZERO); // não lança: quem lê a própria DLQ não pode derrubar o passe

        assertEquals(List.of("RELEASE:0"), consumer.actions);
    }

    @Test
    void renewRefusedByTheBrokerDropsTheRecordInsteadOfWedgingTheReceiver() {
        consumer.stealExpired = true;
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        clock.advance(Duration.ofSeconds(10)); // fora da janela de coalescência
        consumer.expireLock(0); // o lock venceu no broker antes do RENEW chegar

        long start = System.nanoTime();
        assertThrows(LeaseExpiredException.class, () -> receiver.extendLease(m, LOCK));
        assertTrue(Duration.ofNanos(System.nanoTime() - start).compareTo(Duration.ofSeconds(2)) < 0,
                "não espera o resurface de um record que o broker já deu a outro");
        // o receiver segue de pé: um record novo é entregue e confirmado
        consumer.add("b");
        ReceivedMessage next = receive().getFirst();
        receiver.ack(next);
        assertThrows(LeaseExpiredException.class, () -> receiver.ack(m));
    }

    @Test
    void renewedRecordThatNeverComesBackAgesOut() {
        receiver.resurfaceTimeout = Duration.ofMillis(200);
        consumer.neverResurface = true;
        consumer.add("a");
        ReceivedMessage m = receive().getFirst();
        clock.advance(Duration.ofSeconds(10));
        assertThrows(com.example.messaging.MessagingException.class, () -> receiver.extendLease(m, LOCK));

        clock.advance(LOCK.plusSeconds(1));
        consumer.neverResurface = false;
        // depois do lock o record renovado é esquecido: o que volta é uma entrega nova, e a antiga não vale mais
        ReceivedMessage again = receive().getFirst();
        assertEquals("a", again.bodyAsString());
        assertThrows(LeaseExpiredException.class, () -> receiver.ack(m));
        receiver.ack(again);
    }

    /** Um keepAlive por mensagem, todos disparando juntos: uma rodada de RENEW cobre todos, não uma por mensagem. */
    @Test
    void extendLeaseOfManyMessagesRenewsTheBatchOnce() {
        for (int i = 0; i < 5; i++) {
            consumer.add("m" + i);
        }
        List<ReceivedMessage> held = receive();
        assertEquals(5, held.size());
        clock.advance(Duration.ofSeconds(20));

        for (ReceivedMessage m : held) {
            receiver.extendLease(m, LOCK);
        }

        assertEquals(5, consumer.actions.stream().filter(a -> a.startsWith("RENEW")).count(),
                "cada record foi renovado uma vez, não uma vez por extendLease (custo quadrático)");
        held.forEach(receiver::ack);
    }

    /** O poll que devolve os renovados traz no máximo max.poll.records: segurar mais que isso perde os locks (F10). */
    @Test
    void receiverStopsPollingWhileItHoldsAsManyRecordsAsItCanRenew() {
        receiver.withMaxHeld(3);
        for (int i = 0; i < 5; i++) {
            consumer.add("m" + i);
        }
        List<ReceivedMessage> first = receiver.receive(10, Duration.ofMillis(200));
        int pollsWhileHolding = consumer.polls;

        List<ReceivedMessage> more = receiver.receive(10, Duration.ofMillis(300));

        assertTrue(first.size() >= 3);
        assertTrue(more.isEmpty(), "no teto, o receiver não traz mais records");
        assertEquals(pollsWhileHolding, consumer.polls, "no teto, não faz poll");
        first.forEach(receiver::ack);
        consumer.add("depois");
        assertFalse(receiver.receive(10, Duration.ofMillis(200)).isEmpty(), "com folga, volta a receber");
    }

    @Test
    void anExpiredRecordOnItsLastDeliveryGoesToTheDeadLetterInsteadOfBeingReleased() {
        var limited = receiverWithLimit(1, dlq);
        consumer.add("a");
        limited.receive(10, Duration.ofMillis(200));
        clock.advance(LOCK.plusSeconds(1));
        consumer.add("b");

        limited.receive(10, Duration.ofMillis(200));

        assertEquals(1, dlq.sent.size());
        assertEquals("delivery-count-limit", dlq.sent.getFirst().deadLetter().reason());
        assertEquals("a", dlq.sent.getFirst().body().length == 1 ? new String(dlq.sent.getFirst().body()) : "?");
        assertTrue(consumer.actions.contains("ACCEPT:0"));
    }

    @Test
    void closingWhileHoldingARecordOnItsLastDeliveryCopiesItToTheDeadLetter() {
        var limited = receiverWithLimit(1, dlq);
        consumer.add("a");
        limited.receive(10, Duration.ofMillis(200));

        limited.close();

        assertEquals(1, dlq.sent.size());
        assertEquals("delivery-count-limit", dlq.sent.getFirst().deadLetter().reason());
    }

    @Test
    void lastDeliveryWithoutADeadLetterSenderStillReleasesOnExpiry() {
        var limited = receiverWithLimit(1, null);
        consumer.add("a");
        limited.receive(10, Duration.ofMillis(200));
        clock.advance(LOCK.plusSeconds(1));

        limited.receive(10, Duration.ofMillis(200)); // não lança

        assertTrue(consumer.actions.contains("RELEASE:0"));
    }

    @Test
    void notTheLastDeliveryIsReleasedNotDeadLettered() {
        var limited = receiverWithLimit(5, dlq);
        consumer.add("a");
        limited.receive(10, Duration.ofMillis(200));
        clock.advance(LOCK.plusSeconds(1));

        limited.receive(10, Duration.ofMillis(200));

        assertTrue(dlq.sent.isEmpty());
        assertTrue(consumer.actions.contains("RELEASE:0"));
    }
}
