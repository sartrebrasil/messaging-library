package com.example.messaging.spring;

import com.example.messaging.MessageReceiver;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.memory.InMemoryMessaging;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class MeteredLastDeliveryTest {

    @Test
    void countsMessagesDeliveredOnTheLastAllowedDelivery() {
        InMemoryMessaging messaging = new InMemoryMessaging();
        messaging.createQueue("q", InMemoryMessaging.QueueOptions.defaults());
        var meters = new SimpleMeterRegistry();
        messaging.queueSender("q").send(OutgoingMessage.ofText("x"));
        try (MessageReceiver receiver = new MeteredMessageReceiver(messaging.receiver("q"), "kafka", "q", meters, 2)) {
            ReceivedMessage first = receiver.receive(1, Duration.ofSeconds(1)).getFirst();
            assertThat(meters.get("messaging.receive.last.delivery").counter().count()).isZero();
            receiver.nack(first, Duration.ZERO);

            ReceivedMessage second = receiver.receive(1, Duration.ofSeconds(1)).getFirst();

            assertThat(second.deliveryCount().getAsInt()).isEqualTo(2);
            assertThat(meters.get("messaging.receive.last.delivery").tag("provider", "kafka").tag("destination", "q")
                    .counter().count()).isEqualTo(1.0);
        }
    }
}
