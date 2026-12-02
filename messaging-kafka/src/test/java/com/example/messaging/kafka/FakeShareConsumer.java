package com.example.messaging.kafka;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.AcknowledgementCommitCallback;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.InvalidRecordStateException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.metrics.KafkaMetric;
import org.apache.kafka.common.record.TimestampType;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Share consumer em memória com as regras observadas no spike F10 (modo explícito): {@code poll} lança com record sem
 * ack; {@code RENEW} estende o lock mas o record só volta a poder receber ack depois de um {@code poll} que o devolva;
 * ack de lock vencido volta como erro no {@code commitSync}. A reentrega e o vencimento dependem do relógio injetado.
 */
final class FakeShareConsumer implements ShareConsumer<byte[], byte[]> {

    private enum State { DELIVERED, RENEWED }

    private static final class Slot {
        final long offset;
        final byte[] body;
        int deliveryCount;
        State state;
        Instant lockedUntil;
        AcknowledgeType pendingAction;

        Slot(long offset, byte[] body) {
            this.offset = offset;
            this.body = body;
        }
    }

    private final String topic;
    private final Duration lock;
    private final InstantSource clock;
    private final TopicIdPartition partition = new TopicIdPartition(Uuid.randomUuid(), new TopicPartition("t", 0));
    private final Map<Long, Slot> slots = new LinkedHashMap<>();
    private long nextOffset;
    private boolean closed;
    /** Chamado no início de cada poll, antes de devolver; os testes usam para bloquear o poll. */
    volatile Runnable onPoll = () -> { };
    final List<String> actions = new ArrayList<>();
    int polls;
    /** O broker entrega o record vencido a outro membro: este consumer nunca mais o vê. */
    volatile boolean stealExpired;
    /** O poll nunca devolve os records renovados. */
    volatile boolean neverResurface;
    int commits;

    FakeShareConsumer(String topic, Duration lock, InstantSource clock) {
        this.topic = topic;
        this.lock = lock;
        this.clock = clock;
    }

    synchronized void add(String body) {
        slots.put(nextOffset, new Slot(nextOffset, body.getBytes()));
        nextOffset++;
    }

    /** O broker devolve o record a quem o pedir de novo: o lock vence e a contagem sobe. */
    synchronized void expireLock(long offset) {
        Slot slot = slots.get(offset);
        slot.lockedUntil = clock.instant().minusMillis(1);
    }

    private void check() {
        if (closed) {
            throw new IllegalStateException("This consumer has already been closed.");
        }
    }

    private boolean available(Slot slot, Instant now) {
        return slot.lockedUntil == null || !now.isBefore(slot.lockedUntil);
    }

    @Override
    public ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
        onPoll.run();
        synchronized (this) {
            check();
            polls++;
            Instant now = clock.instant();
            for (Slot slot : slots.values()) {
                if (slot.state == State.DELIVERED && slot.pendingAction == null) {
                    throw new IllegalStateException("All records must be acknowledged in explicit acknowledgement mode.");
                }
            }
            List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
            for (Slot slot : slots.values()) {
                if (slot.state == State.RENEWED && neverResurface) {
                    continue;
                }
                if (slot.state == State.RENEWED && !now.isBefore(slot.lockedUntil)) {
                    // o lock renovado venceu antes do poll devolvê-lo: é uma entrega nova
                    slot.deliveryCount++;
                    slot.state = State.DELIVERED;
                    slot.pendingAction = null;
                    slot.lockedUntil = now.plus(lock);
                    out.add(record(slot));
                } else if (slot.state == State.RENEWED) {
                    slot.state = State.DELIVERED;
                    slot.pendingAction = null;
                    out.add(record(slot));
                } else if (slot.state == null && available(slot, now)) {
                    slot.deliveryCount++;
                    slot.state = State.DELIVERED;
                    slot.pendingAction = null;
                    slot.lockedUntil = now.plus(lock);
                    out.add(record(slot));
                }
            }
            if (out.isEmpty()) {
                try {
                    Thread.sleep(Math.min(timeout.toMillis(), 20));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return ConsumerRecords.empty();
            }
            return new ConsumerRecords<>(Map.of(partition.topicPartition(), out), Map.of());
        }
    }

    private ConsumerRecord<byte[], byte[]> record(Slot slot) {
        return new ConsumerRecord<>(topic, 0, slot.offset, 1_700_000_000_000L, TimestampType.CREATE_TIME, 0,
                slot.body.length, null, slot.body, new RecordHeaders(), Optional.empty(),
                Optional.of((short) slot.deliveryCount));
    }

    @Override
    public synchronized void acknowledge(String topic, int partition, long offset, AcknowledgeType type) {
        check();
        Slot slot = slots.get(offset);
        if (slot == null || slot.state != State.DELIVERED || slot.pendingAction != null) {
            throw new IllegalStateException("The record cannot be acknowledged.");
        }
        slot.pendingAction = type;
        actions.add(type.name() + ":" + offset);
    }

    @Override
    public void acknowledge(ConsumerRecord<byte[], byte[]> record, AcknowledgeType type) {
        acknowledge(record.topic(), record.partition(), record.offset(), type);
    }

    @Override
    public void acknowledge(ConsumerRecord<byte[], byte[]> record) {
        acknowledge(record, AcknowledgeType.ACCEPT);
    }

    @Override
    public synchronized Map<TopicIdPartition, Optional<KafkaException>> commitSync() {
        check();
        commits++;
        Instant now = clock.instant();
        Optional<KafkaException> error = Optional.empty();
        boolean sent = false;
        for (Slot slot : new ArrayList<>(slots.values())) {
            if (slot.pendingAction == null) {
                continue;
            }
            sent = true;
            boolean expired = slot.lockedUntil != null && !now.isBefore(slot.lockedUntil);
            AcknowledgeType action = slot.pendingAction;
            slot.pendingAction = null;
            if (expired) {
                error = Optional.of(new InvalidRecordStateException("The record state is invalid."));
                // o lock venceu: o record já está disponível de novo para quem pedir
                if (stealExpired) {
                    slots.remove(slot.offset);
                } else {
                    slot.state = null;
                }
                continue;
            }
            switch (action) {
                case ACCEPT, REJECT -> slots.remove(slot.offset);
                case RELEASE -> {
                    slot.state = null;
                    slot.lockedUntil = null;
                }
                case RENEW -> {
                    slot.state = State.RENEWED;
                    slot.lockedUntil = now.plus(lock);
                }
            }
        }
        return sent ? Map.of(partition, error) : Map.of();
    }

    @Override
    public Map<TopicIdPartition, Optional<KafkaException>> commitSync(Duration timeout) {
        return commitSync();
    }

    @Override
    public Optional<Integer> acquisitionLockTimeoutMs() {
        return Optional.of((int) lock.toMillis());
    }

    @Override
    public synchronized void close() {
        closed = true;
    }

    @Override
    public void close(Duration timeout) {
        close();
    }

    /** Fecha o consumer por fora do receiver (rebalance, queda), como o cliente real faria. */
    void closeFromOutside() {
        close();
    }

    @Override
    public Set<String> subscription() {
        return Set.of(topic);
    }

    @Override
    public void subscribe(java.util.Collection<String> topics) {
    }

    @Override
    public void unsubscribe() {
    }

    @Override
    public void commitAsync() {
    }

    @Override
    public void setAcknowledgementCommitCallback(AcknowledgementCommitCallback callback) {
    }

    @Override
    public Uuid clientInstanceId(Duration timeout) {
        return Uuid.ZERO_UUID;
    }

    @Override
    public Map<MetricName, ? extends org.apache.kafka.common.Metric> metrics() {
        return new HashMap<>();
    }

    @Override
    public void registerMetricForSubscription(KafkaMetric metric) {
    }

    @Override
    public void unregisterMetricFromSubscription(KafkaMetric metric) {
    }

    @Override
    public void wakeup() {
    }
}
