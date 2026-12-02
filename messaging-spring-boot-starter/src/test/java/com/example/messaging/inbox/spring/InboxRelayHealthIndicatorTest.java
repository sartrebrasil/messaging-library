package com.example.messaging.inbox.spring;

import com.example.messaging.inbox.RelayStatus;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class InboxRelayHealthIndicatorTest {

    private static final Duration D = Duration.ofSeconds(30);

    @Test
    void upWhenEveryRelayRuns() {
        var health = new InboxRelayHealthIndicator(() -> Map.of("billing", List.of(new RelayStatus(D, true, false, 0))),
                () -> true).health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void downWhileARelayIsFailing() {
        var health = new InboxRelayHealthIndicator(() -> Map.of("billing", List.of(new RelayStatus(D, true, true, 3))),
                () -> true).health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(health.getDetails().get("billing.PT30S").toString()).contains("FAILING");
    }

    @Test
    void downWhenTheRelayThreadIsGoneWhileTheInboxRuns() {
        var health = new InboxRelayHealthIndicator(() -> Map.of("billing", List.of(new RelayStatus(D, false, false, 1))),
                () -> true).health();
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void upWithoutRelayBands() {
        assertThat(new InboxRelayHealthIndicator(Map::of, () -> true).health().getStatus()).isEqualTo(Status.UP);
    }
}
