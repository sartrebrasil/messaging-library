package com.example.messaging.inbox;

import com.example.messaging.BatchSendResult;
import com.example.messaging.Capabilities;
import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.MessagingException;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.SendResult;
import com.example.messaging.memory.InMemoryMessaging;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DelayRelayTest {

    private static final Duration LEASE = Duration.ofSeconds(5);
    private static final Duration POLL = Duration.ofMillis(100);

    private InMemoryMessaging messaging;
    private DelayRelay relay;

    @BeforeEach
    void setUp() {
        messaging = new InMemoryMessaging();
        messaging.createQueue("main", InMemoryMessaging.QueueOptions.defaults().withLease(LEASE));
        messaging.createQueue("wait", InMemoryMessaging.QueueOptions.defaults().withLease(LEASE));
    }

    @AfterEach
    void tearDown() {
        if (relay != null) {
            relay.stop(Duration.ofSeconds(2));
        }
    }

    private DelayRelay relay(Duration delay, RetryQueue.Relay wiring, Clock clock) {
        relay = new DelayRelay("orders", delay, wiring, POLL, 10, clock);
        relay.start();
        return relay;
    }

    private RetryQueue.Relay wiring() {
        return new RetryQueue.Relay(() -> messaging.receiver("wait"), messaging.queueSender("main"));
    }

    private ReceivedMessage awaitMain(Duration timeout) {
        try (MessageReceiver main = messaging.receiver("main")) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                List<ReceivedMessage> got = main.receive(1, POLL);
                if (!got.isEmpty()) {
                    main.ack(got.getFirst());
                    return got.getFirst();
                }
            }
            return null;
        }
    }

    @Test
    void messageIsForwardedAfterDelay() {
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        long start = System.nanoTime();
        relay(Duration.ofMillis(600), wiring(), Clock.systemUTC());

        ReceivedMessage forwarded = awaitMain(Duration.ofSeconds(5));

        assertEquals("x", forwarded.bodyAsString());
        long elapsedMillis = Duration.ofNanos(System.nanoTime() - start).toMillis();
        assertTrue(elapsedMillis >= 500, "encaminhou cedo demais: " + elapsedMillis + " ms");
    }

    @Test
    void overdueMessageIsForwardedImmediately() {
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        CountingReceiver counting = new CountingReceiver(messaging.receiver("wait"));
        // relógio uma hora à frente: a mensagem venceu há muito (queda longa do relay)
        Clock future = Clock.offset(Clock.systemUTC(), Duration.ofHours(1));
        relay(Duration.ofMinutes(15), new RetryQueue.Relay(() -> counting, messaging.queueSender("main")), future);

        assertEquals("x", awaitMain(Duration.ofSeconds(2)).bodyAsString());
        assertEquals(0, counting.keepAlives.get(), "vencida: encaminha sem segurar o lease");
    }

    @Test
    void forwardKeepsAttributesAndTraceparent() {
        String traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x").withContentType("application/json")
                .withAttribute("tenant", "acme").withTraceparent(traceparent).withDeduplicationId("dedup-1"));
        relay(Duration.ofMillis(100), wiring(), Clock.systemUTC());

        ReceivedMessage forwarded = awaitMain(Duration.ofSeconds(5));

        assertEquals("acme", forwarded.attributes().get("tenant"));
        assertEquals("application/json", forwarded.contentType());
        assertEquals(traceparent, forwarded.traceparent());
    }

    @Test
    void sendFailureReleasesMessage() {
        AtomicInteger attempts = new AtomicInteger();
        MessageSender flaky = new MessageSender() {
            private final MessageSender real = messaging.queueSender("main");

            @Override
            public SendResult send(OutgoingMessage message) {
                if (attempts.getAndIncrement() == 0) {
                    throw new MessagingException("test", "broker fora", null, true);
                }
                return real.send(message);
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
                return real.capabilities();
            }

            @Override
            public void close() {
            }
        };
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        relay(Duration.ofMillis(50), new RetryQueue.Relay(() -> messaging.receiver("wait"), flaky), Clock.systemUTC());

        // o nack(0) devolve a mensagem na hora: a 2ª tentativa passa muito antes do lease de 5 s
        assertEquals("x", awaitMain(Duration.ofSeconds(3)).bodyAsString());
        assertEquals(2, attempts.get());
    }

    @Test
    void sendFailuresBackOffInsteadOfSpinning() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        MessageSender broken = new MessageSender() {
            @Override
            public SendResult send(OutgoingMessage message) {
                attempts.incrementAndGet();
                throw new MessagingException("test", "acesso negado", null, false);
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
                return messaging.queueSender("main").capabilities();
            }

            @Override
            public void close() {
            }
        };
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        relay(Duration.ofMillis(50), new RetryQueue.Relay(() -> messaging.receiver("wait"), broken), Clock.systemUTC());

        Thread.sleep(1500);

        // a mensagem volta vencida a cada nack: sem espera seriam centenas de tentativas, gastando as entregas do broker
        assertTrue(attempts.get() >= 1 && attempts.get() <= 3, "tentativas: " + attempts.get());
    }

    @Test
    void anExceptionInTheLoopDoesNotKillTheRelay() throws Exception {
        AtomicInteger failures = new AtomicInteger(1);
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        // a faixa tem atraso: o keepAlive falha na 1ª mensagem, e o relay reabre o receiver e encaminha na volta
        relay(Duration.ofMillis(300), new RetryQueue.Relay(() -> new CountingReceiver(messaging.receiver("wait"), failures),
                messaging.queueSender("main")), Clock.systemUTC());

        assertEquals("x", awaitMain(Duration.ofSeconds(10)).bodyAsString());
        assertTrue(relay.status().running());
        assertEquals(1, relay.status().failures());
    }

    @Test
    void aSourceThatFailsToOpenIsRetriedWithBackoff() throws Exception {
        AtomicInteger opens = new AtomicInteger();
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        relay(Duration.ofMillis(50), new RetryQueue.Relay(() -> {
            if (opens.getAndIncrement() < 2) {
                throw new IllegalStateException("consumer não abriu");
            }
            return messaging.receiver("wait");
        }, messaging.queueSender("main")), Clock.systemUTC());

        assertEquals("x", awaitMain(Duration.ofSeconds(15)).bodyAsString());
        assertEquals(3, opens.get());
        assertFalse(relay.status().failing(), "voltou a funcionar: o estado sai de falhando");
    }

    @Test
    void forwardedCopyKeepsTheOriginalMessageIdAsDeduplicationId() {
        List<OutgoingMessage> sent = new java.util.concurrent.CopyOnWriteArrayList<>();
        MessageSender recording = new MessageSender() {
            @Override
            public SendResult send(OutgoingMessage message) {
                sent.add(message);
                return new SendResult("x");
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
                return messaging.queueSender("main").capabilities();
            }

            @Override
            public void close() {
            }
        };
        String original = messaging.queueSender("wait").send(OutgoingMessage.ofText("x")).messageId();
        relay(Duration.ofMillis(50), new RetryQueue.Relay(() -> messaging.receiver("wait"), recording), Clock.systemUTC());

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (sent.isEmpty() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        // a cópia cai em outro offset (Kafka): sem o id original a idempotência sem envelope não a reconhece
        assertEquals(original, sent.getFirst().deduplicationId());
    }

    @Test
    void stopReleasesHeldMessages() throws Exception {
        messaging.queueSender("wait").send(OutgoingMessage.ofText("x"));
        relay(Duration.ofMinutes(10), wiring(), Clock.systemUTC());
        Thread.sleep(400); // o relay já recebeu e está segurando

        relay.stop(Duration.ofSeconds(2));

        try (MessageReceiver fresh = messaging.receiver("wait")) {
            // sem o nack do stop, a mensagem só voltaria depois do lease de 5 s
            assertEquals(1, fresh.receive(1, Duration.ofSeconds(1)).size());
        }
    }

    @Test
    void retryQueueWithoutRelayStartsNoThread() {
        List<RetryQueue> queues = List.of(new RetryQueue(Duration.ofSeconds(1), messaging.queueSender("main")));
        assertTrue(DelayRelay.forQueues("orders", queues, POLL, 10, Clock.systemUTC()).isEmpty());
        assertNull(queues.getFirst().relay());
    }

    /** Receiver que conta os {@code keepAlive}. */
    private static final class CountingReceiver implements MessageReceiver {
        final MessageReceiver delegate;
        final AtomicInteger keepAlives = new AtomicInteger();
        /** Quantas das próximas chamadas de {@code keepAlive} lançam. */
        final AtomicInteger failKeepAlives;

        CountingReceiver(MessageReceiver delegate) {
            this(delegate, new AtomicInteger());
        }

        CountingReceiver(MessageReceiver delegate, AtomicInteger failKeepAlives) {
            this.delegate = delegate;
            this.failKeepAlives = failKeepAlives;
        }

        @Override
        public List<ReceivedMessage> receive(int max, Duration wait) {
            return delegate.receive(max, wait);
        }

        @Override
        public void ack(ReceivedMessage message) {
            delegate.ack(message);
        }

        @Override
        public void nack(ReceivedMessage message, Duration redeliverAfter) {
            delegate.nack(message, redeliverAfter);
        }

        @Override
        public void extendLease(ReceivedMessage message, Duration lease) {
            delegate.extendLease(message, lease);
        }

        @Override
        public com.example.messaging.KeepAlive keepAlive(ReceivedMessage message, Duration maxTotal) {
            keepAlives.incrementAndGet();
            if (failKeepAlives.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                throw new IllegalStateException("keepAlive falhou");
            }
            return delegate.keepAlive(message, maxTotal);
        }

        @Override
        public void deadLetter(ReceivedMessage message, String reason) {
            delegate.deadLetter(message, reason);
        }

        @Override
        public void checkAccess() {
            delegate.checkAccess();
        }

        @Override
        public Capabilities capabilities() {
            return delegate.capabilities();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
