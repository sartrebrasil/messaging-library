package com.example.messaging.inbox.spring;

import com.example.messaging.inbox.RelayStatus;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The state of the {@code DelayRelay} threads (ADR-0018). A relay that fails reopens its receiver with backoff and the
 * health shows it; a relay thread that is gone while the inbox runs leaves the messages parked on its band, so that is
 * DOWN too. Without relay bands the details are empty and the status UP.
 */
final class InboxRelayHealthIndicator extends AbstractHealthIndicator {

    private final Supplier<Map<String, List<RelayStatus>>> relays;
    private final BooleanSupplier inboxRunning;

    InboxRelayHealthIndicator(Supplier<Map<String, List<RelayStatus>>> relays, BooleanSupplier inboxRunning) {
        super("Failed to read the inbox relay state");
        this.relays = relays;
        this.inboxRunning = inboxRunning;
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        Map<String, String> details = new LinkedHashMap<>();
        boolean up = true;
        for (Map.Entry<String, List<RelayStatus>> consumer : relays.get().entrySet()) {
            for (RelayStatus status : consumer.getValue()) {
                String key = consumer.getKey() + "." + status.delay();
                if (status.failing()) {
                    up = false;
                    details.put(key, "FAILING (" + status.failures() + " failed cycles)");
                } else if (!status.running() && inboxRunning.getAsBoolean()) {
                    up = false;
                    details.put(key, "NOT RUNNING");
                } else {
                    details.put(key, "UP");
                }
            }
        }
        (up ? builder.up() : builder.down()).withDetails(details);
    }
}
