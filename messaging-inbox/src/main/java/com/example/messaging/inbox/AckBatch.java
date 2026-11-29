package com.example.messaging.inbox;

import com.example.messaging.AckResult;
import com.example.messaging.LeaseExpiredException;
import com.example.messaging.MessageReceiver;
import com.example.messaging.MessagingException;
import com.example.messaging.ReceivedMessage;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Successful acks of one poll, confirmed together with {@link MessageReceiver#ackAll} after every lane finishes
 * and before the leases are closed. A nack stays immediate and never enters here: a failure must not wait for the
 * rest of the poll. One batch per poll, shared by the lanes, so {@link #add} is synchronized.
 */
final class AckBatch {

    private static final System.Logger LOG = System.getLogger(AckBatch.class.getName());

    private record Pending(ReceivedMessage message, InboxMessage inbox, Outcome outcome,
                           OutcomeApplier.Applied applied, long startNanos) {
    }

    private final List<Pending> pending = new ArrayList<>();

    synchronized void add(ReceivedMessage message, InboxMessage inbox, Outcome outcome, OutcomeApplier.Applied applied,
                          long startNanos) {
        pending.add(new Pending(message, inbox, outcome, applied, startNanos));
    }

    void flush(MessageReceiver receiver, ConsumerObserver observer, ConsumerSettings settings, DelayedStrategy strategy) {
        List<Pending> batch;
        synchronized (this) {
            if (pending.isEmpty()) {
                return;
            }
            batch = List.copyOf(pending);
            pending.clear();
        }
        AckResult result;
        try {
            result = receiver.ackAll(batch.stream().map(Pending::message).toList());
        } catch (RuntimeException e) {
            for (Pending item : batch) {
                report(observer, strategy, item, failed(settings.consumer(), item, e));
            }
            return;
        }
        for (Pending item : batch) {
            MessagingException failure = result.failures().get(item.message().messageId());
            report(observer, strategy, item, failure == null ? item.applied() : failed(settings.consumer(), item, failure));
        }
    }

    private static OutcomeApplier.Applied failed(String consumer, Pending item, RuntimeException failure) {
        OutcomeApplier.Applied applied = item.applied();
        if (failure instanceof LeaseExpiredException) {
            LOG.log(System.Logger.Level.WARNING, "Consumer {0}: lease of message {1} expired before the ack; it will "
                    + "be delivered again", consumer, item.message().messageId());
            return new OutcomeApplier.Applied(Effect.ACK_LEASE_EXPIRED, applied.retrySkipped(),
                    applied.budgetExceeded(), null);
        }
        LOG.log(System.Logger.Level.WARNING, "Consumer " + consumer + ": ack of message "
                + item.message().messageId() + " failed", failure);
        return new OutcomeApplier.Applied(Effect.EFFECT_FAILED, applied.retrySkipped(), applied.budgetExceeded(),
                ConsumerObserver.BrokerCall.ACK);
    }

    private static void report(ConsumerObserver observer, DelayedStrategy strategy, Pending item,
                               OutcomeApplier.Applied applied) {
        observer.delivered(new ConsumerObserver.Report(item.message(), item.inbox(), item.outcome(), applied.effect(),
                strategy, applied.retrySkipped(), applied.budgetExceeded(),
                Duration.ofNanos(System.nanoTime() - item.startNanos()), applied.failedCall()));
    }
}
