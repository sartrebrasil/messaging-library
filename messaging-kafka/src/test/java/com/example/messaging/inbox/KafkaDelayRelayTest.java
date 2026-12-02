package com.example.messaging.inbox;

import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.kafka.KafkaBroker;
import com.example.messaging.kafka.KafkaMessageSender;
import com.example.messaging.kafka.KafkaShareMessageReceiver;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * O {@code DelayRelay} contra o Kafka real, com atraso de 75 s (mais de dois locks de 30 s). Mora no pacote da inbox
 * porque o relay é interno dela. Só roda com {@code -Dkafka.measure=true}: leva minutos.
 */
@EnabledIfSystemProperty(named = "kafka.measure", matches = "true")
@Testcontainers(disabledWithoutDocker = true)
class KafkaDelayRelayTest {

    @Test
    void relayHoldsAcrossSeveralLocksAndForwardsOnTime() throws Exception {
        KafkaBroker.start();
        int n = 50;
        Duration delay = Duration.ofSeconds(75);
        String id = UUID.randomUUID().toString();
        String band = KafkaBroker.topic("relay-band-" + id, 1);
        String main = KafkaBroker.topic("relay-main-" + id, 1);
        KafkaBroker.prepareGroup("relay-band-g-" + id, 30000, 25);
        KafkaBroker.prepareGroup("relay-main-g-" + id, 30000, 25);
        try (Producer<byte[], byte[]> producer = KafkaBroker.producer()) {
            MessageSender bandSender = KafkaMessageSender.forTopic(producer, band, 1 << 20);
            MessageSender mainSender = KafkaMessageSender.forTopic(producer, main, 1 << 20);
            List<OutgoingMessage> batch = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                batch.add(OutgoingMessage.ofText("m" + i));
            }
            long sentAt = System.nanoTime();
            bandSender.sendAll(batch);
            DelayRelay relay = new DelayRelay("orders", delay, new RetryQueue.Relay(
                    () -> new KafkaShareMessageReceiver(KafkaBroker.shareConsumer("relay-band-g-" + id), band,
                            Duration.ofSeconds(30), 25, null), mainSender), Duration.ofSeconds(1), 10, Clock.systemUTC());
            relay.start();
            Set<String> forwarded = new HashSet<>();
            int duplicates = 0;
            long firstMs = -1;
            try (MessageReceiver out = new KafkaShareMessageReceiver(KafkaBroker.shareConsumer("relay-main-g-" + id), main,
                    Duration.ofSeconds(30), 25, null)) {
                while (Duration.ofNanos(System.nanoTime() - sentAt).toSeconds() < 150 && forwarded.size() < n) {
                    for (ReceivedMessage m : out.receive(50, Duration.ofSeconds(1))) {
                        if (firstMs < 0) {
                            firstMs = Duration.ofNanos(System.nanoTime() - sentAt).toMillis();
                        }
                        if (!forwarded.add(m.bodyAsString())) {
                            duplicates++;
                        }
                        out.ack(m);
                    }
                }
            } finally {
                relay.stop(Duration.ofSeconds(5));
            }
            long lastMs = Duration.ofNanos(System.nanoTime() - sentAt).toMillis();
            System.out.println("MEASURE relay: forwarded=" + forwarded.size() + " of " + n + " duplicates=" + duplicates
                    + " first at " + firstMs + " ms, all at " + lastMs + " ms (delay 75000 ms)");
            assertEquals(n, forwarded.size());
            assertEquals(0, duplicates);
            assertTrue(firstMs >= delay.toMillis() - 1000, "encaminhou cedo demais: " + firstMs);
        }
    }
}
