package com.example.messaging.inbox;

import com.example.messaging.KeepAlive;
import com.example.messaging.MessageReceiver;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Persistent delay for brokers with no TTL (ADR-0018): reads one band of {@code retry-queues}, waits until
 * {@code enqueuedAt + delay} holding the lease with {@code keepAlive}, then copies the message to the main destination
 * and acks it. Every band has a fixed delay, so messages arrive nearly in due order and a message that is already due
 * (after a long outage, say) is forwarded at once, without holding anything. The user's handler never sees the wait.
 *
 * <p>One platform thread per band. A send failure releases the message ({@code nack(0)}) to try again; a stop releases
 * everything still held. Failure on the ack after a send forwards the message twice at worst, never zero times, which
 * the inbox idempotency absorbs.</p>
 */
final class DelayRelay {

    private static final System.Logger LOG = System.getLogger(DelayRelay.class.getName());
    private static final Duration RECEIVE_FAILURE_WAIT = Duration.ofSeconds(1);
    private static final Duration MAX_REOPEN_WAIT = Duration.ofSeconds(30);
    /** Margin over {@code delay + pollWait} for the lease to outlive the longest wait. */
    private static final Duration HOLD_SLACK = Duration.ofSeconds(30);

    private final String consumer;
    private final Duration delay;
    private final RetryQueue.Relay relay;
    private final Duration pollWait;
    private final int maxPerPoll;
    private final Clock clock;
    private final StopSignal stop = new StopSignal();
    private Thread thread;
    private volatile boolean failing;
    private final java.util.concurrent.atomic.AtomicLong failures = new java.util.concurrent.atomic.AtomicLong();

    DelayRelay(String consumer, Duration delay, RetryQueue.Relay relay, Duration pollWait, int maxPerPoll, Clock clock) {
        this.consumer = Objects.requireNonNull(consumer, "consumer");
        this.delay = Objects.requireNonNull(delay, "delay");
        this.relay = Objects.requireNonNull(relay, "relay");
        this.pollWait = Objects.requireNonNull(pollWait, "pollWait");
        this.clock = Objects.requireNonNull(clock, "clock");
        if (maxPerPoll < 1) {
            throw new IllegalArgumentException("maxPerPoll must be >= 1: " + maxPerPoll);
        }
        this.maxPerPoll = maxPerPoll;
    }

    /** One relay for each band that has a {@link RetryQueue.Relay}; none for the others. Not started. */
    static List<DelayRelay> forQueues(String consumer, List<RetryQueue> queues, Duration pollWait, int maxPerPoll,
                                      Clock clock) {
        List<DelayRelay> relays = new ArrayList<>();
        for (RetryQueue queue : queues) {
            if (queue.relay() != null) {
                relays.add(new DelayRelay(consumer, queue.delay(), queue.relay(), pollWait, maxPerPoll, clock));
            }
        }
        return relays;
    }

    synchronized void start() {
        if (thread != null) {
            return;
        }
        thread = Thread.ofPlatform()
                .name("inbox-" + consumer + "-relay-" + delay)
                .uncaughtExceptionHandler((t, e) -> LOG.log(System.Logger.Level.ERROR,
                        "Consumer " + consumer + ": relay " + t.getName() + " died", e))
                .unstarted(this::run);
        thread.start();
    }

    /** Stops receiving, releases what is held and waits up to {@code timeout} for the thread. */
    void stop(Duration timeout) {
        stop.stop();
        Thread running;
        synchronized (this) {
            running = thread;
        }
        if (running == null) {
            return;
        }
        try {
            running.join(timeout);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (running.isAlive()) {
            LOG.log(System.Logger.Level.WARNING, "Consumer {0}: relay {1} still running after {2}", consumer,
                    running.getName(), timeout);
        }
    }

    /** Whether the relay thread is alive and whether its last cycle failed; for health and metrics. */
    RelayStatus status() {
        Thread running;
        synchronized (this) {
            running = thread;
        }
        return new RelayStatus(delay, running != null && running.isAlive() && !stop.stopping(), failing, failures.get());
    }

    /**
     * Survives anything a cycle throws (a source that does not open, a {@code keepAlive} that fails, a broker error):
     * the failure is logged and counted, the receiver is closed and opened again after a growing wait. A relay that
     * died silently would leave the messages parked on its band while the inbox kept confirming the main destination.
     */
    private void run() {
        long wait = RECEIVE_FAILURE_WAIT.toMillis();
        try {
            while (!stop.stopping()) {
                MessageReceiver receiver = null;
                try {
                    receiver = relay.source().get();
                    while (!stop.stopping()) {
                        List<ReceivedMessage> messages = receiver.receive(maxPerPoll, pollWait);
                        failing = false;
                        wait = RECEIVE_FAILURE_WAIT.toMillis();
                        forward(receiver, messages);
                    }
                } catch (RuntimeException e) {
                    if (stop.stopping()) {
                        return;
                    }
                    failing = true;
                    failures.incrementAndGet();
                    LOG.log(System.Logger.Level.ERROR, "Consumer " + consumer + ": relay " + delay
                            + " cycle failed, reopening in " + Duration.ofMillis(wait), e);
                } finally {
                    if (receiver != null) {
                        try {
                            receiver.close();
                        } catch (RuntimeException ignored) {
                            // a receiver that fails to close is dropped
                        }
                    }
                }
                if (!stop.stopping()) {
                    stop.sleep(Duration.ofMillis(wait));
                    wait = Math.min(wait * 2, MAX_REOPEN_WAIT.toMillis());
                }
            }
        } catch (InterruptedException e) {
            // stop during a backoff
        }
    }

    /** The messages of one poll in order; each waits for its own due time. */
    private void forward(MessageReceiver receiver, List<ReceivedMessage> messages) {
        List<KeepAlive> leases = new ArrayList<>(messages.size());
        try {
            Instant now = clock.instant();
            for (ReceivedMessage message : messages) {
                // an overdue message needs no lease: it goes out in this very loop
                leases.add(dueAt(message).isAfter(now) ? receiver.keepAlive(message, hold(message)) : null);
            }
            for (ReceivedMessage message : messages) {
                if (!waitUntilDue(message)) {
                    release(receiver, message);
                    continue;
                }
                try {
                    // the copy lands on another offset/id: the original id travels as deduplicationId so the inbox idempotency still
                    // recognizes it without an envelope (the adapters keep it as the message id, as Rabbit does)
                    relay.target().send(OutgoingMessage.copyOf(message).withDeduplicationId(Copies.deduplicationId(message.messageId())));
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, "Consumer " + consumer + ": relay " + delay + " could not "
                            + "forward " + message.messageId() + "; it returns to the band", e);
                    release(receiver, message);
                    if (!backOff()) {
                        return;
                    }
                    continue;
                }
                try {
                    receiver.ack(message);
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, "Consumer " + consumer + ": relay " + delay + " forwarded "
                            + message.messageId() + " but could not ack it; it may be forwarded twice", e);
                }
            }
        } finally {
            leases.stream().filter(Objects::nonNull).forEach(KeepAlive::close);
        }
    }

    /**
     * The released message comes back already due: without a wait a broken target (an ACL change, a deleted topic)
     * would spin the band and spend the broker deliveries in seconds. {@code false} when the relay is stopping.
     */
    private boolean backOff() {
        try {
            stop.sleep(RECEIVE_FAILURE_WAIT);
            return true;
        } catch (InterruptedException e) {
            return false;
        }
    }

    private Instant dueAt(ReceivedMessage message) {
        return message.enqueuedAt() == null ? message.receivedAt() : message.enqueuedAt().plus(delay);
    }

    /** The lease must outlive the wait of the last message of the poll. */
    private Duration hold(ReceivedMessage message) {
        return Duration.between(clock.instant(), dueAt(message)).plus(pollWait).plus(HOLD_SLACK);
    }

    /** {@code false} when the relay is stopping before the message is due. */
    private boolean waitUntilDue(ReceivedMessage message) {
        Duration wait = Duration.between(clock.instant(), dueAt(message));
        if (wait.isNegative() || wait.isZero()) {
            return true;
        }
        try {
            stop.sleep(wait);
            return true;
        } catch (InterruptedException e) {
            return false;
        }
    }

    private void release(MessageReceiver receiver, ReceivedMessage message) {
        try {
            receiver.nack(message, Duration.ZERO);
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Consumer " + consumer + ": relay " + delay + " could not release "
                    + message.messageId() + "; it returns when its lease expires", e);
        }
    }
}
