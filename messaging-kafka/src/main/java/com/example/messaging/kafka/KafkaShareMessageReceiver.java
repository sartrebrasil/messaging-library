package com.example.messaging.kafka;

import com.example.messaging.AckResult;
import com.example.messaging.Capabilities;
import com.example.messaging.DeadLetterInfo;
import com.example.messaging.KeepAlive;
import com.example.messaging.LeaseExpiredException;
import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.MessagingException;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.spi.LeaseKeeper;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Recebimento de um tópico Kafka por share group (KIP-932) com lease controlado pela lib (ADR-0012). Um receiver é dono
 * de um {@link ShareConsumer} em modo de ack {@code explicit}, que não é thread-safe: todo acesso passa por um lock.
 *
 * <p>As regras do cliente, medidas no spike F10, moldam o desenho:</p>
 * <ul>
 *   <li>{@code poll} lança se algum record do poll anterior ficou sem ack. O receiver nunca devolve esse erro ao
 *       chamador: antes de cada {@code poll}, o que ainda está em mãos e dentro do prazo é renovado ({@code RENEW}), e o
 *       que passou do prazo é devolvido ({@code RELEASE}).</li>
 *   <li>Depois de um {@code RENEW}, o record só aceita novo ack quando um {@code poll} o devolve de novo. O
 *       {@code poll} que faz isso pode trazer records novos: ficam num buffer e saem no próximo {@code receive}, e
 *       passam a ser renovados com os demais. {@code extendLease} e {@code ack} fazem esse {@code poll} sozinhos, então
 *       o {@code keepAlive} funciona mesmo com o worker preso no handler, sem nenhum {@code receive} no meio.</li>
 *   <li>O lock do broker é do grupo ({@code share.record.lock.duration.ms}). {@code ack} e {@code nack} confirmam na hora
 *       ({@code commitSync}); um ack de lock vencido volta como erro por partição, que vira
 *       {@link LeaseExpiredException}. {@code ackAll} manda o lote em um único {@code commitSync} e, como o erro vem por
 *       partição, falha todas as mensagens do lote da partição afetada.</li>
 *   <li>{@code nack} devolve na hora ({@code RELEASE}); o Kafka não tem atraso ({@code delayedRedelivery = false}).</li>
 *   <li>{@code deadLetter} envia uma cópia ao {@code deadLetterSender} e depois confirma ({@code ACCEPT}).</li>
 * </ul>
 */
public final class KafkaShareMessageReceiver implements MessageReceiver {

    public static final Duration DEFAULT_LOCK_DURATION = Duration.ofSeconds(30);
    public static final int DEFAULT_DELIVERY_COUNT_LIMIT = 5;
    /** {@code max.poll.records} que {@link #consumerConfig} usa quando a aplicação não define. */
    public static final int DEFAULT_MAX_POLL_RECORDS = 500;
    /** Records em mãos que o receiver segura com {@value #DEFAULT_MAX_POLL_RECORDS} de {@code max.poll.records}: 200 foi medido sem perda por 60 s (F10). */
    public static final int DEFAULT_MAX_HELD = 200;

    /** Motivo do dead letter feito pelo receiver quando um {@code nack} chega na última entrega. */
    static final String LAST_DELIVERY_REASON = "delivery-count-limit";
    private static final System.Logger LOG = System.getLogger(KafkaShareMessageReceiver.class.getName());
    private static final String ACK_MODE = "share.acknowledgement.mode";
    private static final Duration POLL_SLICE = Duration.ofMillis(200);
    private static final Duration RESURFACE_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_BATCH = 500;
    /** Um {@code extendLease} dentro de 1/6 do lock da última renovação não renova de novo. */
    private static final int RENEW_COALESCE = 6;

    private final ShareConsumer<byte[], byte[]> consumer;
    private final String topic;
    private volatile int deliveryCountLimit;
    private final MessageSender deadLetterSender;
    private final InstantSource clock;
    private final LeaseKeeper keeper = new LeaseKeeper(this::extendLease);
    private final ReentrantLock lock = new ReentrantLock();
    /** Records em mãos do receiver (no buffer ou entregues) e ainda sem ack, por id. */
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private Admin admin;
    private String group;
    private boolean groupConfigRead;
    private Duration lockDuration;
    /** Records em mãos acima disto o receiver não pega mais: o poll devolve no máximo {@code max.poll.records} renovados. */
    private int maxHeld = DEFAULT_MAX_HELD;
    /** Quanto o {@code ack} e o {@code extendLease} esperam o {@code poll} devolver um record renovado. */
    Duration resurfaceTimeout = RESURFACE_TIMEOUT;
    private long stamps;
    private volatile boolean closed;
    private boolean warnedLastDelivery;

    public KafkaShareMessageReceiver(ShareConsumer<byte[], byte[]> consumer, String topic) {
        this(consumer, topic, DEFAULT_LOCK_DURATION, DEFAULT_DELIVERY_COUNT_LIMIT, null);
    }

    /**
     * O receiver passa a ser dono do consumer: assina o tópico e o fecha em {@link #close()}. O consumer precisa estar
     * em modo explícito ({@link #consumerConfig}).
     *
     * @param lockDuration       {@code group.share.record.lock.duration.ms} do grupo; vale até o cliente informar o valor real
     * @param deliveryCountLimit {@code group.share.delivery.count.limit} do grupo
     * @param deadLetterSender   destino de {@link #deadLetter}; {@code null} sem DLQ
     */
    public KafkaShareMessageReceiver(ShareConsumer<byte[], byte[]> consumer, String topic, Duration lockDuration,
                                     int deliveryCountLimit, MessageSender deadLetterSender) {
        this(consumer, topic, lockDuration, deliveryCountLimit, deadLetterSender, InstantSource.system());
    }

    KafkaShareMessageReceiver(ShareConsumer<byte[], byte[]> consumer, String topic, Duration lockDuration,
                              int deliveryCountLimit, MessageSender deadLetterSender, InstantSource clock) {
        if (lockDuration.isNegative() || lockDuration.isZero()) {
            throw new IllegalArgumentException("lockDuration precisa ser positivo: " + lockDuration);
        }
        if (deliveryCountLimit < 1) {
            throw new IllegalArgumentException("deliveryCountLimit precisa ser >= 1: " + deliveryCountLimit);
        }
        this.consumer = consumer;
        this.topic = topic;
        this.lockDuration = lockDuration;
        this.deliveryCountLimit = deliveryCountLimit;
        this.deadLetterSender = deadLetterSender;
        this.clock = clock;
        consumer.subscribe(List.of(topic));
    }

    /**
     * Configuração de um consumer para este receiver: bytes crus e ack explícito. O modo implícito confirma sozinho no
     * próximo {@code poll}, o que apagaria o lease controlado pela lib.
     *
     * @throws IllegalArgumentException {@code share.acknowledgement.mode} diferente de {@code explicit}
     */
    public static Map<String, Object> consumerConfig(Map<String, ?> config) {
        Object mode = config.get(ACK_MODE);
        if (mode != null && !"explicit".equals(mode.toString())) {
            throw new IllegalArgumentException(ACK_MODE + " precisa ser explicit (era " + mode + ")");
        }
        Map<String, Object> result = new HashMap<>(config);
        result.put(ACK_MODE, "explicit");
        // limita o que um poll traz para o buffer enquanto o worker está preso num handler (ADR-0012)
        result.putIfAbsent("max.poll.records", String.valueOf(DEFAULT_MAX_POLL_RECORDS));
        result.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        result.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return result;
    }

    /**
     * Quantos records o receiver segura ao mesmo tempo (entregues mais buffer). O {@code poll} que devolve os records
     * renovados traz no máximo {@code max.poll.records} por vez, e perto desse teto a renovação não fecha e os locks
     * vencem (medido no F10 com lock de 2 s: 200 em mãos com {@code max.poll.records=500} não perderam nada em 60 s;
     * 200 com 100 perderam 100, e 100 com 100 perderam os 100). O padrão ({@value #DEFAULT_MAX_HELD}) é o que foi
     * medido com o {@code max.poll.records} de {@link #consumerConfig} ({@value #DEFAULT_MAX_POLL_RECORDS}); ao mudar
     * um, mantenha a razão de 40% ou menos.
     */
    public KafkaShareMessageReceiver withMaxHeld(int maxHeld) {
        if (maxHeld < 1) {
            throw new IllegalArgumentException("maxHeld precisa ser >= 1: " + maxHeld);
        }
        lock.lock();
        try {
            this.maxHeld = maxHeld;
        } finally {
            lock.unlock();
        }
        return this;
    }

    /** Records em mãos do receiver (entregues mais o buffer): para testes e diagnóstico. */
    int held() {
        lock.lock();
        try {
            return entries.size();
        } finally {
            lock.unlock();
        }
    }

    /** O limite em uso: o declarado, ou o do grupo se for menor ({@link #withAdmin}). */
    public int deliveryCountLimit() {
        return deliveryCountLimit;
    }

    /** Um record em mãos do receiver. Mutável, só com o lock. */
    private static final class Entry {
        final long stamp;
        final String id;
        final String topic;
        final int partition;
        final long offset;
        ConsumerRecord<byte[], byte[]> record;
        /** Quando o lock do broker foi tomado ou renovado pela última vez. */
        Instant lockedAt;
        /** Fim do lease informado a quem consome; só vale depois da entrega. */
        Instant leaseExpiresAt;
        boolean handed;
        /** Renovado e à espera de um {@code poll} que o devolva: ainda não aceita ack. */
        boolean renewedPending;

        Entry(long stamp, ConsumerRecord<byte[], byte[]> record, Instant lockedAt) {
            this.stamp = stamp;
            this.id = KafkaCodec.messageId(record.topic(), record.partition(), record.offset());
            this.topic = record.topic();
            this.partition = record.partition();
            this.offset = record.offset();
            this.record = record;
            this.lockedAt = lockedAt;
        }
    }

    private record Handle(KafkaShareMessageReceiver owner, String id, long stamp) {
    }

    @Override
    public List<ReceivedMessage> receive(int maxMessages, Duration maxWait) {
        ensureOpen();
        if (maxMessages < 1) {
            throw new IllegalArgumentException("maxMessages precisa ser >= 1: " + maxMessages);
        }
        if (maxWait.isNegative()) {
            throw new IllegalArgumentException("maxWait negativo: " + maxWait);
        }
        if (!groupConfigRead) {
            groupConfigRead = true;
            syncGroupConfig();
        }
        int max = Math.min(maxMessages, MAX_BATCH);
        long deadline = System.nanoTime() + maxWait.toNanos();
        while (true) {
            boolean atCapacity = false;
            lock.lock();
            try {
                if (closed) {
                    return List.of();
                }
                List<ReceivedMessage> ready = drain(max);
                if (!ready.isEmpty()) {
                    return ready;
                }
                long remaining = deadline - System.nanoTime();
                if (entries.size() >= maxHeld) {
                    // no teto: esperar acks (de outras threads) em vez de trazer mais records que não dá para renovar
                    atCapacity = true;
                } else {
                    releaseExpiredAndRenewHeld();
                    poll(Duration.ofNanos(Math.max(0, Math.min(remaining, POLL_SLICE.toNanos()))));
                    ready = drain(max);
                    if (!ready.isEmpty()) {
                        return ready;
                    }
                }
            } finally {
                lock.unlock();
            }
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                return List.of();
            }
            if (atCapacity) {
                try {
                    Thread.sleep(Duration.ofNanos(Math.min(left, POLL_SLICE.toNanos())));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return List.of();
                }
            }
        }
    }

    /** Entrega os records do buffer que já podem ser confirmados. Chamado com o lock. */
    private List<ReceivedMessage> drain(int max) {
        List<ReceivedMessage> out = new ArrayList<>();
        Instant now = clock.instant();
        for (Entry entry : entries.values()) {
            if (out.size() >= max) {
                break;
            }
            if (entry.handed || entry.renewedPending) {
                continue;
            }
            Instant expires = entry.lockedAt.plus(lockDuration);
            if (!now.isBefore(expires)) {
                // esperou no buffer além do lock: o broker já o devolveu, o próximo poll limpa
                entry.handed = true;
                entry.leaseExpiresAt = expires;
                continue;
            }
            entry.handed = true;
            entry.leaseExpiresAt = expires;
            if (!warnedLastDelivery && entry.record.deliveryCount().map(c -> c >= deliveryCountLimit).orElse(false)) {
                warnedLastDelivery = true;
                LOG.log(System.Logger.Level.WARNING, "Receiver de " + topic + ": " + entry.id + " está na última entrega ("
                        + deliveryCountLimit + "); sem dead letter, o broker o arquiva");
            }
            out.add(KafkaCodec.fromRecord(entry.record, entry.lockedAt, lockDuration, new Handle(this, entry.id, entry.stamp)));
        }
        return out;
    }

    /**
     * Prepara o próximo {@code poll}: o cliente exige ack em tudo que o poll anterior devolveu. O que passou do prazo
     * volta ao broker; o resto é renovado. Chamado com o lock.
     */
    private void releaseExpiredAndRenewHeld() {
        Instant now = clock.instant();
        boolean acknowledged = false;
        List<Entry> renewed = new ArrayList<>();
        for (Entry entry : new ArrayList<>(entries.values())) {
            if (entry.renewedPending) {
                // renovado e nunca devolvido pelo poll: o lock já venceu, o record foi para outro membro ou foi arquivado
                if (!now.isBefore(entry.lockedAt.plus(lockDuration))) {
                    entries.remove(entry.id);
                }
                continue;
            }
            Instant expires = entry.handed ? entry.leaseExpiresAt : entry.lockedAt.plus(lockDuration);
            boolean expired = !now.isBefore(expires);
            // na última entrega, devolver é perder: o broker arquiva o record em silêncio (ADR-0012)
            boolean saved = expired && deadLetterLastDelivery(entry);
            AcknowledgeType type = saved ? AcknowledgeType.ACCEPT : expired ? AcknowledgeType.RELEASE : AcknowledgeType.RENEW;
            if (!call(() -> consumer.acknowledge(entry.record, type))) {
                // o cliente já não reconhece o record: não é mais nosso
                entries.remove(entry.id);
                continue;
            }
            acknowledged = true;
            if (expired) {
                entries.remove(entry.id);
            } else {
                entry.renewedPending = true;
                entry.lockedAt = now;
                renewed.add(entry);
            }
        }
        if (acknowledged) {
            // um RENEW recusado (lock vencido antes de chegar) volta como erro da partição, e o record não volta mais
            Map<String, KafkaException> refused = commitErrors(renewed);
            renewed.stream().filter(e -> refused.containsKey(e.id)).forEach(e -> entries.remove(e.id));
        }
    }

    /** Um {@code poll} e a absorção dos records: devolvidos de uma renovação ou novos. Chamado com o lock. */
    private void poll(Duration timeout) {
        ConsumerRecords<byte[], byte[]> records;
        try {
            records = consumer.poll(timeout);
        } catch (IllegalStateException e) {
            // consumer fechado por fora, ou um record sem ack que o receiver não conhecia
            throw new LeaseExpiredException(KafkaErrors.PROVIDER, "poll " + topic + ": " + e.getMessage(), e);
        } catch (KafkaException e) {
            throw KafkaErrors.translate("poll " + topic, e);
        }
        lockDuration = consumer.acquisitionLockTimeoutMs().map(Duration::ofMillis).orElse(lockDuration);
        Instant now = clock.instant();
        for (ConsumerRecord<byte[], byte[]> record : records) {
            String id = KafkaCodec.messageId(record.topic(), record.partition(), record.offset());
            Entry entry = entries.get(id);
            if (entry != null && entry.renewedPending) {
                entry.record = record;
                entry.renewedPending = false;
            } else {
                entries.put(id, new Entry(++stamps, record, now));
            }
        }
    }

    /**
     * Faz o {@code poll} que devolve os records renovados, renovando antes os que ele próprio trouxe. Chamado com o lock.
     *
     * @throws MessagingException os renovados não voltaram a tempo
     */
    private void resurface() {
        long deadline = System.nanoTime() + resurfaceTimeout.toNanos();
        while (entries.values().stream().anyMatch(e -> e.renewedPending)) {
            if (System.nanoTime() > deadline) {
                throw new MessagingException(KafkaErrors.PROVIDER, "poll " + topic
                        + ": o record renovado não voltou em " + resurfaceTimeout, null, true);
            }
            releaseExpiredAndRenewHeld();
            poll(Duration.ofMillis(100));
        }
    }

    @Override
    public void ack(ReceivedMessage message) {
        keeper.release(message);
        settle(List.of(message), AcknowledgeType.ACCEPT, "ack").values().stream().findFirst().ifPresent(e -> {
            throw e;
        });
    }

    @Override
    public boolean batchesAck() {
        return true;
    }

    @Override
    public AckResult ackAll(List<ReceivedMessage> messages) {
        messages.forEach(keeper::release);
        Map<String, MessagingException> failures = settle(messages, AcknowledgeType.ACCEPT, "ackAll");
        // as falhas saem por messageId da mensagem, que pode ser o deduplicationId da cópia e não o tópico-partição-offset
        Map<String, String> publicIds = new HashMap<>();
        for (ReceivedMessage message : messages) {
            if (message.handle() instanceof Handle handle) {
                publicIds.put(handle.id(), message.messageId());
            }
        }
        Map<String, MessagingException> byMessageId = new HashMap<>();
        failures.forEach((id, failure) -> byMessageId.put(publicIds.getOrDefault(id, id), failure));
        return new AckResult(byMessageId);
    }

    /** Sempre imediato (RELEASE): o Kafka não tem atraso ({@link Capabilities#delayedRedelivery()} é {@code false}). */
    @Override
    public void nack(ReceivedMessage message, Duration redeliverAfter) {
        if (redeliverAfter.isNegative() || !redeliverAfter.isZero()) {
            throw new IllegalArgumentException("O Kafka não tem atraso no nack; esperado " + Duration.ZERO + ", veio "
                    + redeliverAfter);
        }
        if (message.deliveryCount().orElse(0) >= deliveryCountLimit) {
            // O broker arquiva o record em silêncio depois do limite: sem a DLQ, esta devolução o perderia (ADR-0012)
            if (deadLetterSender != null) {
                deadLetter(message, LAST_DELIVERY_REASON);
                return;
            }
            LOG.log(System.Logger.Level.ERROR, "Receiver de " + topic + " devolve " + message.messageId()
                    + " na entrega " + message.deliveryCount().getAsInt() + " do limite " + deliveryCountLimit
                    + " e não tem sender de DLQ: o broker arquiva o record em silêncio");
        }
        keeper.release(message);
        settle(List.of(message), AcknowledgeType.RELEASE, "nack").values().stream().findFirst().ifPresent(e -> {
            throw e;
        });
    }

    /**
     * Confirma as mensagens com o mesmo tipo de ack, num só {@code commitSync}. Devolve as falhas por id; nenhuma
     * mensagem falha em silêncio. Mensagem de outro receiver lança {@link IllegalArgumentException}.
     */
    private Map<String, MessagingException> settle(List<ReceivedMessage> messages, AcknowledgeType type, String operation) {
        List<Handle> handles = new ArrayList<>(messages.size());
        for (ReceivedMessage message : messages) {
            handles.add(own(message));
        }
        Map<String, MessagingException> failures = new HashMap<>();
        lock.lock();
        try {
            ensureOpen();
            Instant now = clock.instant();
            List<Entry> targets = new ArrayList<>();
            for (Handle handle : handles) {
                Entry entry = entries.get(handle.id());
                if (entry == null || entry.stamp != handle.stamp() || !entry.handed
                        || !now.isBefore(entry.leaseExpiresAt)) {
                    failures.put(handle.id(), expired(operation, handle.id()));
                } else {
                    targets.add(entry);
                }
            }
            try {
                resurface();
            } catch (MessagingException | IllegalStateException e) {
                MessagingException failure = e instanceof MessagingException me ? me : expired(operation, "poll");
                targets.forEach(t -> failures.put(t.id, failure));
                return failures;
            }
            Set<TopicIdPartition> bad = new HashSet<>();
            List<Entry> sent = new ArrayList<>();
            for (Entry entry : targets) {
                // o resurface pode ter perdido o record (lock vencido durante a espera)
                if (entries.get(entry.id) != entry || entry.renewedPending) {
                    failures.put(entry.id, expired(operation, entry.id));
                } else if (call(() -> consumer.acknowledge(entry.record, type))) {
                    sent.add(entry);
                } else {
                    failures.put(entry.id, expired(operation, entry.id));
                }
            }
            Map<String, KafkaException> errors = commitErrors(sent);
            for (Entry entry : sent) {
                entries.remove(entry.id);
                KafkaException error = errors.get(entry.id);
                if (error != null) {
                    failures.put(entry.id, KafkaErrors.translate(operation + " " + topic, error));
                }
            }
        } finally {
            lock.unlock();
        }
        return failures;
    }

    /** {@code commitSync} e o erro de cada entrada enviada, pela partição dela. Chamado com o lock. */
    private Map<String, KafkaException> commitErrors(List<Entry> sent) {
        Map<String, KafkaException> errors = new HashMap<>();
        Map<TopicIdPartition, Optional<KafkaException>> result = commit();
        for (Entry entry : sent) {
            for (Map.Entry<TopicIdPartition, Optional<KafkaException>> partition : result.entrySet()) {
                if (partition.getKey().topic().equals(entry.topic) && partition.getKey().partition() == entry.partition
                        && partition.getValue().isPresent()) {
                    errors.put(entry.id, partition.getValue().get());
                }
            }
        }
        return errors;
    }

    /** {@code commitSync}; consumer fechado por fora vira lease vencido. Chamado com o lock. */
    private Map<TopicIdPartition, Optional<KafkaException>> commit() {
        try {
            return consumer.commitSync();
        } catch (IllegalStateException e) {
            throw new LeaseExpiredException(KafkaErrors.PROVIDER, "commit " + topic + ": " + e.getMessage(), e);
        } catch (KafkaException e) {
            throw KafkaErrors.translate("commit " + topic, e);
        }
    }

    /** {@code false} quando o cliente recusou o ack (record já não é nosso). Consumer fechado vira lease vencido. */
    private boolean call(Runnable action) {
        try {
            action.run();
            return true;
        } catch (IllegalStateException e) {
            if (closedByOutside(e)) {
                throw new LeaseExpiredException(KafkaErrors.PROVIDER, topic + ": " + e.getMessage(), e);
            }
            return false;
        }
    }

    private static boolean closedByOutside(IllegalStateException e) {
        return e.getMessage() != null && e.getMessage().contains("closed");
    }

    /**
     * Renova o lock do record e o devolve ao alcance do ack. O lock do broker é do grupo: {@code lease} acima dele não
     * vale mais que um lock.
     */
    @Override
    public void extendLease(ReceivedMessage message, Duration lease) {
        Handle handle = own(message);
        lock.lock();
        try {
            ensureOpen();
            Entry entry = entries.get(handle.id());
            Instant now = clock.instant();
            if (entry == null || entry.stamp != handle.stamp() || !entry.handed || !now.isBefore(entry.leaseExpiresAt)) {
                throw expired("extendLease", handle.id());
            }
            // Um keepAlive por mensagem dispara quase junto, e uma rodada renova todos os records em mãos: quem chega
            // logo depois de uma rodada não renova de novo (senão o custo é quadrático e os locks vencem, F10).
            if (now.isBefore(entry.lockedAt.plus(lockDuration.dividedBy(RENEW_COALESCE)))) {
                entry.leaseExpiresAt = max(entry.leaseExpiresAt, entry.lockedAt.plus(lockDuration));
                return;
            }
            releaseExpiredAndRenewHeld();
            resurface();
            if (entries.get(handle.id()) != entry) {
                throw expired("extendLease", handle.id());
            }
            Instant until = entry.lockedAt.plus(lockDuration);
            if (until.isAfter(entry.leaseExpiresAt)) {
                entry.leaseExpiresAt = until;
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public KeepAlive keepAlive(ReceivedMessage message, Duration maxTotal) {
        own(message);
        return keeper.keep(message, maxTotal);
    }

    @Override
    public void deadLetter(ReceivedMessage message, String reason) {
        own(message);
        if (deadLetterSender == null) {
            throw new UnsupportedOperationException("Receiver de " + topic + " sem sender de DLQ configurado");
        }
        // Envio antes do ack: falha entre os dois gera duplicata na DLQ, nunca perda (ADR-0005)
        deadLetterSender.send(deadLetterCopy(message, reason));
        ack(message);
    }

    private static OutgoingMessage deadLetterCopy(ReceivedMessage message, String reason) {
        return OutgoingMessage.copyOf(message).withOrderingKey(null)
                .withDeadLetter(new DeadLetterInfo(message.messageId(), reason));
    }

    /**
     * Um record na última entrega que o receiver vai devolver (lease vencido, fechamento): copia para a DLQ em vez de
     * deixar o broker arquivar. Sem sender, só o log (como o {@code nack}). Melhor esforço: a cópia sai antes de o record
     * ser confirmado, então uma falha aqui pode duplicar na DLQ, não perder.
     *
     * @return {@code true} quando a cópia foi enviada
     */
    private boolean deadLetterLastDelivery(Entry entry) {
        if (entry.record.deliveryCount().orElse((short) 0) < deliveryCountLimit) {
            return false;
        }
        if (deadLetterSender == null) {
            LOG.log(System.Logger.Level.ERROR, "Receiver de " + topic + " devolve " + entry.id + " na entrega "
                    + entry.record.deliveryCount().get() + " do limite " + deliveryCountLimit
                    + " e não tem sender de DLQ: o broker arquiva o record em silêncio");
            return false;
        }
        try {
            ReceivedMessage message = KafkaCodec.fromRecord(entry.record, entry.lockedAt, lockDuration, null);
            deadLetterSender.send(deadLetterCopy(message, LAST_DELIVERY_REASON));
            return true;
        } catch (RuntimeException e) {
            LOG.log(System.Logger.Level.ERROR, "Receiver de " + topic + ": não consegui copiar " + entry.id
                    + " para a DLQ na última entrega; o broker o arquiva", e);
            return false;
        }
    }

    /**
     * Cópia com a checagem de acesso do {@link #checkAccess}: o share consumer não tem API de metadados, então a
     * checagem usa o {@link Admin} da aplicação (que continua dela e não é fechado aqui).
     */
    public KafkaShareMessageReceiver withAdmin(Admin admin, String group) {
        this.admin = admin;
        this.group = group;
        return this;
    }

    /**
     * Lê o limite de entregas e o lock reais do share group: um limite declarado maior que o do grupo desligaria a
     * guarda da última entrega, e o lock de outra duração desalinharia o lease. Usa o do grupo, com aviso. Uma vez por
     * receiver (e de novo em {@link #checkAccess}); sem {@code Admin} ou sem permissão, fica o declarado.
     */
    private void syncGroupConfig() {
        if (admin == null || group == null) {
            return;
        }
        ConfigResource resource = new ConfigResource(ConfigResource.Type.GROUP, group);
        try {
            Config config = admin.describeConfigs(List.of(resource)).all().get(30, TimeUnit.SECONDS).get(resource);
            ConfigEntry limit = config.get("share.delivery.count.limit");
            ConfigEntry lockMs = config.get("share.record.lock.duration.ms");
            lock.lock();
            try {
                if (limit != null && limit.value() != null && Integer.parseInt(limit.value()) < deliveryCountLimit) {
                    LOG.log(System.Logger.Level.WARNING, "Receiver de " + topic + ": o share group " + group
                            + " tem delivery.count.limit " + limit.value() + ", abaixo do declarado " + deliveryCountLimit
                            + "; usando o do grupo");
                    deliveryCountLimit = Integer.parseInt(limit.value());
                }
                if (lockMs != null && lockMs.value() != null && Long.parseLong(lockMs.value()) > 0) {
                    lockDuration = Duration.ofMillis(Long.parseLong(lockMs.value()));
                }
            } finally {
                lock.unlock();
            }
        } catch (ExecutionException | TimeoutException | RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Receiver de " + topic + ": não li a config do share group " + group
                    + "; ficam o limite e o lock declarados", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Descreve o tópico pelo {@link Admin} configurado; sem {@code Admin}, só confere que o receiver está aberto. */
    @Override
    public void checkAccess() {
        ensureOpen();
        if (admin == null) {
            return;
        }
        syncGroupConfig();
        try {
            admin.describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw KafkaErrors.translate("checkAccess " + topic, e);
        } catch (TimeoutException e) {
            throw new MessagingException(KafkaErrors.PROVIDER, "checkAccess " + topic + ": sem resposta em 30s", e, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessagingException(KafkaErrors.PROVIDER, "checkAccess " + topic + ": interrompido", e, false);
        }
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(KafkaMessageSender.DEFAULT_MAX_MESSAGE_BYTES, MAX_BATCH, false, Duration.ZERO, false,
                false, false, true);
    }

    /** Fecha o consumer: o que estava em mãos volta ao grupo quando o lock vence. */
    @Override
    public void close() {
        closed = true;
        keeper.close();
        lock.lock();
        try {
            // o que está em mãos volta ao grupo quando o lock vence; na última entrega o broker arquivaria em silêncio
            entries.values().forEach(this::deadLetterLastDelivery);
            entries.clear();
            consumer.close(Duration.ofSeconds(5));
        } finally {
            lock.unlock();
        }
    }

    private static Instant max(Instant a, Instant b) {
        return a.isAfter(b) ? a : b;
    }

    private Handle own(ReceivedMessage message) {
        ensureOpen();
        if (!(message.handle() instanceof Handle handle) || handle.owner() != this) {
            throw new IllegalArgumentException("Mensagem recebida por outro receiver: " + message.messageId());
        }
        return handle;
    }

    private LeaseExpiredException expired(String operation, String id) {
        return new LeaseExpiredException(KafkaErrors.PROVIDER, operation + " " + topic + ": lease vencido de " + id, null);
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("KafkaShareMessageReceiver fechado: " + topic);
        }
    }
}
