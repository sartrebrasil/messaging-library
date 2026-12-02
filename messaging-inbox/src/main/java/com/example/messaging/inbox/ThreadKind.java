package com.example.messaging.inbox;

/**
 * Kind of thread of the consumer workers and key lanes (ADR-0009, ADR-0016). {@link #PLATFORM} is the default.
 * {@link #VIRTUAL} on Java 21 pins the carrier thread whenever a {@code synchronized} block blocks (JEP 491 only fixes
 * it in Java 24), and JMS and AMQP clients use plenty of them: turn it on per consumer, after measuring with the
 * loadtest ({@code *-virtual} profiles). The dead-letter pass and the {@code DelayRelay} always run on platform
 * threads.
 */
public enum ThreadKind {
    PLATFORM,
    VIRTUAL;

    /** A new builder of this kind of thread; callers set the name. */
    Thread.Builder builder() {
        return this == VIRTUAL ? Thread.ofVirtual() : Thread.ofPlatform();
    }
}
