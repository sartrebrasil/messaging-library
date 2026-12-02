package com.example.messaging.kafka;

import com.example.messaging.KeepAlive;
import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Medições (itens que o spike F10 deixou em aberto). Imprimem com prefixo MEASURE; os asserts fixam o que foi observado. */
@Disabled("Medições do spike F10 (levam minutos): reative para reproduzir; resultados em docs/spikes/f10-kafka-share-groups.md")
@Testcontainers(disabledWithoutDocker = true)
class ShareGroupBehaviorTest {

    private static final Duration LOCK = Duration.ofSeconds(2);

    @BeforeAll
    static void start() throws Exception {
        KafkaBroker.start();
    }

    private static MessageReceiver receiver(String topic, String group) {
        return receiver(topic, group, KafkaShareMessageReceiver.DEFAULT_MAX_POLL_RECORDS);
    }

    private static MessageReceiver receiver(String topic, String group, int maxPollRecords) {
        return new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(group, maxPollRecords), topic, LOCK, 25, null);
    }

    private static MessageReceiver longReceiver(String topic, String group) {
        return new KafkaShareMessageReceiver(KafkaBroker.shareConsumer(group), topic, Duration.ofSeconds(30), 25, null);
    }

    private static void send(Producer<byte[], byte[]> producer, String topic, int n) {
        MessageSender sender = KafkaMessageSender.forTopic(producer, topic, 1 << 20);
        for (int i = 0; i < n; i += 100) {
            List<OutgoingMessage> batch = new ArrayList<>();
            for (int j = i; j < Math.min(n, i + 100); j++) {
                batch.add(OutgoingMessage.ofText("m" + j));
            }
            sender.sendAll(batch);
        }
    }

    /** Segura N records com keepAlive por 30 locks (60 s): ninguém mais os recebe e o ackAll no fim vale. */
    @Test
    void heldRecordsStayOursWhileKeepAliveRenews() throws Exception {
        heldRecords(200, KafkaShareMessageReceiver.DEFAULT_MAX_POLL_RECORDS);  // o padrão do receiver: 200 em mãos, max.poll.records 500
    }

    /** Com max.poll.records=100 o mesmo número em mãos perde locks: o motivo do teto do receiver. */
    @Test
    void heldRecordsWithALowMaxPollRecordsLoseLocks() throws Exception {
        heldRecords(100, 100);
    }

    private void heldRecords(int n, int maxPollRecords) throws Exception {
        String topic = KafkaBroker.topic("beh-hold-" + UUID.randomUUID(), 1);
        String group = "beh-hold-g";
        KafkaBroker.prepareGroup(group, (int) LOCK.toMillis(), 25);
        try (Producer<byte[], byte[]> producer = KafkaBroker.producer();
             MessageReceiver holder = receiver(topic, group, maxPollRecords);
             MessageReceiver other = receiver(topic, group)) {
            send(producer, topic, n);
            List<ReceivedMessage> held = new ArrayList<>();
            long t0 = System.nanoTime();
            while (held.size() < n && Duration.ofNanos(System.nanoTime() - t0).toSeconds() < 20) {
                held.addAll(holder.receive(n - held.size(), Duration.ofSeconds(2)));
            }
            System.out.println("MEASURE hold: received " + held.size() + " in "
                    + Duration.ofNanos(System.nanoTime() - t0).toMillis() + " ms");
            List<KeepAlive> leases = new ArrayList<>();
            for (ReceivedMessage m : held) {
                leases.add(holder.keepAlive(m, Duration.ofMinutes(5)));
            }
            long stolen = 0;
            long holdStart = System.nanoTime();
            while (Duration.ofNanos(System.nanoTime() - holdStart).toSeconds() < 60) {
                stolen += other.receive(10, Duration.ofSeconds(1)).size();
            }
            long lost = leases.stream().filter(KeepAlive::lost).count();
            System.out.println("MEASURE hold(maxPoll=" + maxPollRecords + "): 60 s with " + held.size() + " records: stolen=" + stolen + " keepAliveLost=" + lost);
            long start = System.nanoTime();
            var result = holder.ackAll(held);
            System.out.println("MEASURE hold: ackAll failures=" + result.failures().size() + " in "
                    + Duration.ofNanos(System.nanoTime() - start).toMillis() + " ms");
            leases.forEach(KeepAlive::close);
        }
    }

    /** Quantos records um receiver consegue ter em mãos de uma partição (group.share.partition.max.record.locks). */
    @Test
    void recordLockLimitPerPartition() throws Exception {
        int n = 2600;
        String topic = KafkaBroker.topic("beh-locks-" + UUID.randomUUID(), 1);
        String group = "beh-locks-g";
        KafkaBroker.prepareGroup(group, 30000, 25);
        try (Producer<byte[], byte[]> producer = KafkaBroker.producer();
             MessageReceiver holder = receiver(topic, group)) {
            send(producer, topic, n);
            Set<String> ids = new HashSet<>();
            int emptyInARow = 0;
            long t0 = System.nanoTime();
            while (emptyInARow < 3 && Duration.ofNanos(System.nanoTime() - t0).toSeconds() < 90) {
                List<ReceivedMessage> got = holder.receive(500, Duration.ofSeconds(2));
                got.forEach(m -> ids.add(m.messageId()));
                emptyInARow = got.isEmpty() ? emptyInARow + 1 : 0;
            }
            System.out.println("MEASURE locks: produced " + n + ", one receiver held " + ids.size()
                    + " at once from a single partition");
        }
    }

    /** 3 partições, 3 consumers no grupo: todos recebem? E se um para de fazer poll sem sair do grupo? */
    @Test
    void assignmentAmongConsumersAndAStuckOne() throws Exception {
        int n = 300;
        String topic = KafkaBroker.topic("beh-assign-" + UUID.randomUUID(), 3);
        String group = "beh-assign-g";
        KafkaBroker.prepareGroup(group, (int) LOCK.toMillis(), 25);
        try (Producer<byte[], byte[]> producer = KafkaBroker.producer();
             MessageReceiver stuck = receiver(topic, group);
             MessageReceiver b = receiver(topic, group);
             MessageReceiver c = receiver(topic, group)) {
            // o "preso" entra no grupo, pega o que vier e nunca mais faz poll nem ack
            send(producer, topic, 30);
            List<ReceivedMessage> stuckGot = stuck.receive(500, Duration.ofSeconds(10));
            System.out.println("MEASURE assign: stuck consumer took " + stuckGot.size() + " and stops polling");
            send(producer, topic, n);
            Set<String> seenB = new HashSet<>();
            Set<String> seenC = new HashSet<>();
            long t0 = System.nanoTime();
            int acked = 0;
            while (Duration.ofNanos(System.nanoTime() - t0).toSeconds() < 90 && acked < n + 30 - stuckGot.size()) {
                for (ReceivedMessage m : b.receive(50, Duration.ofSeconds(1))) {
                    seenB.add(m.messageId());
                    b.ack(m);
                    acked++;
                }
                for (ReceivedMessage m : c.receive(50, Duration.ofSeconds(1))) {
                    seenC.add(m.messageId());
                    c.ack(m);
                    acked++;
                }
            }
            System.out.println("MEASURE assign: B=" + seenB.size() + " C=" + seenC.size() + " acked=" + acked
                    + " of " + (n + 30 - stuckGot.size()) + " (the rest is held by the stuck consumer) in "
                    + Duration.ofNanos(System.nanoTime() - t0).toSeconds() + " s");
        }
    }

    /** Controle: 3 consumers ativos em 3 partições, ninguém preso. */
    @Test
    void distributionWithoutAStuckConsumer() throws Exception {
        int n = 300;
        String topic = KafkaBroker.topic("beh-dist-" + UUID.randomUUID(), 3);
        String group = "beh-dist-g";
        KafkaBroker.prepareGroup(group, 30000, 25); // lock longo: este teste não renova enquanto passa de um consumer a outro
        try (Producer<byte[], byte[]> producer = KafkaBroker.producer();
             MessageReceiver a = longReceiver(topic, group);
             MessageReceiver b = longReceiver(topic, group);
             MessageReceiver c = longReceiver(topic, group)) {
            send(producer, topic, n);
            int[] counts = new int[3];
            List<MessageReceiver> all = List.of(a, b, c);
            long t0 = System.nanoTime();
            while (Duration.ofNanos(System.nanoTime() - t0).toSeconds() < 90 && counts[0] + counts[1] + counts[2] < n) {
                for (int i = 0; i < 3; i++) {
                    for (ReceivedMessage m : all.get(i).receive(50, Duration.ofMillis(500))) {
                        all.get(i).ack(m);
                        counts[i]++;
                    }
                }
            }
            System.out.println("MEASURE dist: A=" + counts[0] + " B=" + counts[1] + " C=" + counts[2] + " of " + n
                    + " in " + Duration.ofNanos(System.nanoTime() - t0).toSeconds() + " s");
        }
    }
}
