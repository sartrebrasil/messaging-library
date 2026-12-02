package com.example.messaging.kafka;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Spike descartável (ver docs/spikes/f10-kafka-share-groups.md). Imprime o observado com prefixo SPIKE. */
@Disabled("Spike concluído; ver docs/spikes/f10-kafka-share-groups.md. Reative para reproduzir.")
@Testcontainers(disabledWithoutDocker = true)
class ShareGroupSpikeTest {

    @BeforeAll
    static void start() throws Exception {
        KafkaBroker.start();
    }

    private static void send(String topic, int n) throws Exception {
        try (Producer<byte[], byte[]> p = KafkaBroker.producer()) {
            for (int i = 0; i < n; i++) {
                p.send(new ProducerRecord<>(topic, ("m" + i).getBytes())).get();
            }
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> pollSome(KafkaShareConsumer<byte[], byte[]> c, int atLeast, Duration max) {
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        long end = System.nanoTime() + max.toNanos();
        while (out.size() < atLeast && System.nanoTime() < end) {
            c.poll(Duration.ofMillis(500)).forEach(out::add);
        }
        return out;
    }

    @Test
    void firstDeliveryCountIsOne() throws Exception {
        String t = KafkaBroker.topic("spike-dc", 1);
        KafkaBroker.prepareGroup("spike-dc-g", 2000);
        try (var c = KafkaBroker.shareConsumer("spike-dc-g")) {
            c.subscribe(List.of(t));
            c.poll(Duration.ofSeconds(3));
            send(t, 1);
            var rs = pollSome(c, 1, Duration.ofSeconds(10));
            System.out.println("SPIKE deliveryCount first=" + rs.get(0).deliveryCount()
                    + " lockTimeoutMs=" + c.acquisitionLockTimeoutMs());
            c.acknowledge(rs.get(0), AcknowledgeType.RELEASE);
            c.commitSync();
            var again = pollSome(c, 1, Duration.ofSeconds(30));
            System.out.println("SPIKE deliveryCount after RELEASE=" + again.get(0).deliveryCount());
        }
    }

    @Test
    void ackAfterLockExpiredReturnsError() throws Exception {
        String t = KafkaBroker.topic("spike-expired", 1);
        KafkaBroker.prepareGroup("spike-expired-g", 2000);
        send(t, 1);
        try (var c = KafkaBroker.shareConsumer("spike-expired-g")) {
            c.subscribe(List.of(t));
            var rs = pollSome(c, 1, Duration.ofSeconds(30));
            Thread.sleep(4000);
            try {
                c.acknowledge(rs.get(0), AcknowledgeType.ACCEPT);
                var result = c.commitSync();
                System.out.println("SPIKE expired ack commitSync result=" + result);
            } catch (Exception e) {
                System.out.println("SPIKE expired ack threw " + e);
            }
        }
    }

    @Test
    void renewExtendsLock() throws Exception {
        String t = KafkaBroker.topic("spike-renew", 1);
        KafkaBroker.prepareGroup("spike-renew-g", 2000);
        send(t, 1);
        try (var c = KafkaBroker.shareConsumer("spike-renew-g");
             var other = KafkaBroker.shareConsumer("spike-renew-g")) {
            c.subscribe(List.of(t));
            other.subscribe(List.of(t));
            var rs = pollSome(c, 1, Duration.ofSeconds(30));
            ConsumerRecord<byte[], byte[]> rec = rs.get(0);
            long redelivered = 0;
            long start = System.nanoTime();
            for (int i = 0; i < 5; i++) {
                Thread.sleep(1000);
                try {
                    c.acknowledge(rec, AcknowledgeType.RENEW);
                    System.out.println("SPIKE renew#" + i + " commitSync=" + c.commitSync());
                } catch (Exception e) {
                    System.out.println("SPIKE renew#" + i + " threw " + e);
                }
                redelivered += other.poll(Duration.ofMillis(200)).count();
                // a renovação devolve o record no próximo poll do mesmo consumer?
                var back = c.poll(Duration.ofMillis(500));
                System.out.println("SPIKE renew#" + i + " poll after renew returned " + back.count()
                        + (back.isEmpty() ? "" : " deliveryCount=" + back.iterator().next().deliveryCount()
                        + " sameOffset=" + (back.iterator().next().offset() == rec.offset())));
                if (!back.isEmpty()) { rec = back.iterator().next(); }
            }
            System.out.println("SPIKE renew: redeliveries to other consumer in " + (System.nanoTime() - start) / 1_000_000 + "ms with 2s lock = " + redelivered);
            try {
                c.acknowledge(rec, AcknowledgeType.ACCEPT);
                System.out.println("SPIKE accept after renews=" + c.commitSync());
            } catch (Exception e) {
                System.out.println("SPIKE accept after renews threw " + e);
            }
        }
    }

    @Test
    void pollWithUnackedRecordsInExplicitMode() throws Exception {
        String t = KafkaBroker.topic("spike-unacked", 1);
        KafkaBroker.prepareGroup("spike-unacked-g", 30000);
        send(t, 3);
        try (var c = KafkaBroker.shareConsumer("spike-unacked-g")) {
            c.subscribe(List.of(t));
            var rs = pollSome(c, 1, Duration.ofSeconds(30));
            System.out.println("SPIKE first poll count=" + rs.size());
            try {
                ConsumerRecords<byte[], byte[]> next = c.poll(Duration.ofSeconds(2));
                System.out.println("SPIKE second poll w/ unacked returned " + next.count());
            } catch (Exception e) {
                System.out.println("SPIKE second poll w/ unacked threw " + e);
            }
            // acknowledge 1 only, poll again
            try {
                c.acknowledge(rs.get(0), AcknowledgeType.ACCEPT);
                ConsumerRecords<byte[], byte[]> next = c.poll(Duration.ofSeconds(2));
                System.out.println("SPIKE poll w/ partial ack returned " + next.count());
            } catch (Exception e) {
                System.out.println("SPIKE poll w/ partial ack threw " + e);
            }
        }
    }

    @Test
    void renewHoldsManyLocks() throws Exception {
        String t = KafkaBroker.topic("spike-locks", 1);
        KafkaBroker.prepareGroup("spike-locks-g", 2000);
        try (Producer<byte[], byte[]> p = KafkaBroker.producer()) {
            for (int i = 0; i < 2500; i++) {
                p.send(new ProducerRecord<>(t, ("m" + i).getBytes()));
            }
            p.flush();
        }
        try (var c = KafkaBroker.shareConsumer("spike-locks-g")) {
            c.subscribe(List.of(t));
            List<ConsumerRecord<byte[], byte[]>> held = new ArrayList<>();
            long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            int emptyPolls = 0;
            while (System.nanoTime() < end && (emptyPolls < 3 || held.isEmpty())) {
                var batch = c.poll(Duration.ofMillis(500));
                if (batch.isEmpty()) emptyPolls++; else { emptyPolls = 0; batch.forEach(held::add); }
                // reter tudo sem ack bloqueia o poll seguinte? marcamos RENEW para liberar o poll
                for (var r : batch) { c.acknowledge(r, AcknowledgeType.RENEW); }
            }
            System.out.println("SPIKE locks: acquired=" + held.size());
            long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            int rounds = 0;
            int errors = 0;
            while (System.nanoTime() < until) {
                Thread.sleep(1000);
                for (var r : held) {
                    try { c.acknowledge(r, AcknowledgeType.RENEW); } catch (Exception e) { errors++; }
                }
                try { var res = c.commitSync(); if (res.values().stream().anyMatch(java.util.Optional::isPresent)) errors++; }
                catch (Exception e) { errors++; System.out.println("SPIKE locks commit threw " + e); }
                rounds++;
            }
            System.out.println("SPIKE locks: rounds=" + rounds + " errors=" + errors);
        }
    }

    @Test
    void acceptRightAfterRenewWithoutPoll() throws Exception {
        String t = KafkaBroker.topic("spike-renew-accept", 1);
        KafkaBroker.prepareGroup("spike-renew-accept-g", 3000);
        send(t, 3);
        try (var c = KafkaBroker.shareConsumer("spike-renew-accept-g")) {
            c.subscribe(List.of(t));
            var rs = pollSome(c, 3, Duration.ofSeconds(30));
            System.out.println("SPIKE B polled=" + rs.size());
            // RENEW de uma só; as outras seguem pendentes
            c.acknowledge(rs.get(0), AcknowledgeType.RENEW);
            System.out.println("SPIKE B renew#0 commit=" + c.commitSync());
            try {
                c.acknowledge(rs.get(0), AcknowledgeType.ACCEPT);
                System.out.println("SPIKE B accept right after renew (no poll) commit=" + c.commitSync());
            } catch (Exception e) {
                System.out.println("SPIKE B accept right after renew (no poll) threw " + e);
            }
            // acks das demais, depois poll(0): o que volta?
            c.acknowledge(rs.get(1), AcknowledgeType.RENEW);
            c.acknowledge(rs.get(2), AcknowledgeType.ACCEPT);
            c.commitSync();
            var back = c.poll(Duration.ofMillis(1000));
            System.out.println("SPIKE B poll after partial renew returned " + back.count() + " offsets="
                    + java.util.stream.StreamSupport.stream(back.spliterator(), false).map(r -> r.offset()).toList());
            for (var r : back) { c.acknowledge(r, AcknowledgeType.ACCEPT); }
            System.out.println("SPIKE B final commit=" + c.commitSync());
            // ainda há algo no tópico?
            Thread.sleep(4000);
            System.out.println("SPIKE B leftover after 4s=" + c.poll(Duration.ofSeconds(2)).count());
        }
    }
}
