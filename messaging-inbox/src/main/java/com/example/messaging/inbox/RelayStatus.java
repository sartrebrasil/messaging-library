package com.example.messaging.inbox;

import java.time.Duration;

/**
 * State of a {@link DelayRelay}, for health and metrics.
 *
 * @param delay    the band delay
 * @param running  the relay thread is alive and not stopping
 * @param failing  the last cycle failed and the relay is waiting to reopen its receiver
 * @param failures cycles that failed since the start
 */
public record RelayStatus(Duration delay, boolean running, boolean failing, long failures) {
}
