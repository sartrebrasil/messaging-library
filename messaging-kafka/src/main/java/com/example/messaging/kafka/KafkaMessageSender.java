package com.example.messaging.kafka;

import com.example.messaging.BatchSendResult;
import com.example.messaging.Capabilities;
import com.example.messaging.MessageSender;
import com.example.messaging.MessageTooLargeException;
import com.example.messaging.MessagingException;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.SendResult;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Envio para um tópico Kafka (ADR-0012), sobre um {@link Producer} da aplicação: compartilhável entre
 * senders e fechado por quem o criou (ADR-0011), então {@link #close()} não o fecha.
 *
 * <ul>
 *   <li>{@code send} espera o ack do broker até o {@link #DEFAULT_SEND_TIMEOUT} (ou o de {@link #withSendTimeout}).</li>
 *   <li>{@code sendAll} envia todas as mensagens antes de esperar a primeira, e devolve as falhas por posição.</li>
 *   <li>O tamanho (corpo, key e headers) é validado antes de enviar, com o limite que a aplicação configurou
 *       (alinhe a {@code max.request.size} e {@code message.max.bytes}).</li>
 * </ul>
 */
public final class KafkaMessageSender implements MessageSender {

    public static final long DEFAULT_MAX_MESSAGE_BYTES = 1024 * 1024;
    public static final Duration DEFAULT_SEND_TIMEOUT = Duration.ofSeconds(30);

    private final Producer<byte[], byte[]> producer;
    private final String topic;
    private final long maxMessageBytes;
    private final Duration sendTimeout;
    private volatile boolean closed;

    private KafkaMessageSender(Producer<byte[], byte[]> producer, String topic, long maxMessageBytes, Duration sendTimeout) {
        this.producer = producer;
        this.topic = topic;
        this.maxMessageBytes = maxMessageBytes;
        this.sendTimeout = sendTimeout;
    }

    /** O producer continua de quem o criou: {@link #close()} não o fecha. */
    public static KafkaMessageSender forTopic(Producer<byte[], byte[]> producer, String topic, long maxMessageBytes) {
        return new KafkaMessageSender(producer, topic, maxMessageBytes, DEFAULT_SEND_TIMEOUT);
    }

    /** Cópia com outro prazo de espera do ack, para caber no timeout de quem chama. */
    public KafkaMessageSender withSendTimeout(Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("sendTimeout precisa ser positivo: " + timeout);
        }
        return new KafkaMessageSender(producer, topic, maxMessageBytes, timeout);
    }

    @Override
    public SendResult send(OutgoingMessage message) {
        ensureOpen();
        return await(dispatch(message));
    }

    @Override
    public BatchSendResult sendAll(List<OutgoingMessage> messages) {
        ensureOpen();
        Map<Integer, SendResult> sent = new HashMap<>();
        Map<Integer, MessagingException> failures = new HashMap<>();
        Map<Integer, Future<RecordMetadata>> pending = new HashMap<>();
        for (int i = 0; i < messages.size(); i++) {
            try {
                pending.put(i, dispatch(messages.get(i)));
            } catch (MessagingException e) {
                failures.put(i, e);
            }
        }
        pending.forEach((index, future) -> {
            try {
                sent.put(index, await(future));
            } catch (MessagingException e) {
                failures.put(index, e);
            }
        });
        return new BatchSendResult(sent, failures);
    }

    /** Busca os metadados do tópico: falha se ele não existir ou o acesso for negado. */
    @Override
    public void checkAccess() {
        ensureOpen();
        try {
            producer.partitionsFor(topic);
        } catch (RuntimeException e) {
            throw KafkaErrors.translate("checkAccess " + topic, e);
        }
    }

    @Override
    public Capabilities capabilities() {
        // sem ordem no consumo (share groups) e sem deduplicação no envio (ADR-0012)
        return new Capabilities(maxMessageBytes, 1, false, Duration.ZERO, false, false, false, false);
    }

    @Override
    public void close() {
        // o producer é da aplicação (ADR-0011)
        closed = true;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("KafkaMessageSender fechado: " + topic);
        }
    }

    private Future<RecordMetadata> dispatch(OutgoingMessage message) {
        ProducerRecord<byte[], byte[]> record = KafkaCodec.toRecord(topic, message);
        long size = record.value().length + (record.key() == null ? 0 : record.key().length);
        for (Header header : record.headers()) {
            size += header.key().length() + header.value().length;
        }
        if (size > maxMessageBytes) {
            throw new MessageTooLargeException(KafkaErrors.PROVIDER, "Mensagem com " + size + " bytes; limite "
                    + maxMessageBytes, null);
        }
        try {
            return producer.send(record);
        } catch (RuntimeException e) {
            throw KafkaErrors.translate("send " + topic, e);
        }
    }

    private SendResult await(Future<RecordMetadata> future) {
        try {
            RecordMetadata metadata = future.get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            return new SendResult(KafkaCodec.messageId(metadata.topic(), metadata.partition(), metadata.offset()));
        } catch (ExecutionException e) {
            throw KafkaErrors.translate("send " + topic, e);
        } catch (TimeoutException e) {
            future.cancel(false);
            throw new MessagingException(KafkaErrors.PROVIDER, "send " + topic + ": sem ack em " + sendTimeout, e, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MessagingException(KafkaErrors.PROVIDER, "send " + topic + ": interrompido", e, false);
        }
    }
}
