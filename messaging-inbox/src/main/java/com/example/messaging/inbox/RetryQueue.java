package com.example.messaging.inbox;

import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * One band of the {@code retry-queues} strategy (ADR-0002): a destination whose infrastructure returns messages to
 * the main destination after {@code delay}. The library cannot check that TTL.
 *
 * <p>On a broker with no TTL and no dead-letter return (Kafka), set a {@link Relay}: the consumer then runs a
 * {@link DelayRelay} that reads the band and forwards each message to the main destination once it is due
 * (ADR-0018).</p>
 *
 * @param relay {@code null} when the broker returns the messages itself
 */
public record RetryQueue(Duration delay, MessageSender sender, Relay relay) {

    /**
     * @param source receivers of the band, one new receiver per call (the relay opens one per band)
     * @param target the main destination the due messages go to
     */
    public record Relay(Supplier<MessageReceiver> source, MessageSender target) {

        public Relay {
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(target, "target");
        }
    }

    public RetryQueue(Duration delay, MessageSender sender) {
        this(delay, sender, null);
    }

    public RetryQueue {
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(sender, "sender");
        if (delay.isNegative() || delay.isZero()) {
            throw new IllegalArgumentException("retry queue delay must be positive: " + delay);
        }
    }
}
