package com.example.messaging.kafka;

import com.example.messaging.DeadLetterInfo;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import com.example.messaging.spi.AttributeCodec;
import com.example.messaging.spi.ReservedAttributes;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalInt;

/**
 * Mensagem no formato de um record Kafka: corpo binário nativo, atributos, {@code contentType} e
 * {@code traceparent} como headers (sem empacotar), {@code orderingKey} como key. O Kafka não tem id de
 * mensagem: o {@code messageId} é {@code topic-partition-offset}, estável entre entregas. O
 * {@code deduplicationId} não tem onde ir e não é gravado.
 */
final class KafkaCodec {

    private KafkaCodec() {
    }

    static ProducerRecord<byte[], byte[]> toRecord(String topic, OutgoingMessage message) {
        byte[] key = message.orderingKey() == null ? null : message.orderingKey().getBytes(StandardCharsets.UTF_8);
        ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic, null, key, message.body());
        message.attributes().forEach((name, value) -> add(record, name, value));
        if (message.contentType() != null) {
            add(record, ReservedAttributes.CONTENT_TYPE, message.contentType());
        }
        if (message.traceparent() != null) {
            add(record, ReservedAttributes.TRACEPARENT, message.traceparent());
        }
        if (message.deadLetter() != null) {
            add(record, ReservedAttributes.DEAD_LETTER, message.deadLetter().toAttributeValue());
        }
        return record;
    }

    static ReceivedMessage fromRecord(ConsumerRecord<byte[], byte[]> record, Instant receivedAt, Duration lock, Object handle) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            // valor nulo vem de produtor de fora; sem valor não há atributo
            if (header.value() != null) {
                headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
            }
        }
        String deadLetter = headers.get(ReservedAttributes.DEAD_LETTER);
        OptionalInt deliveryCount = record.deliveryCount().isPresent()
                ? OptionalInt.of(record.deliveryCount().get()) : OptionalInt.empty();
        Instant enqueuedAt = record.timestamp() == ConsumerRecord.NO_TIMESTAMP ? null : Instant.ofEpochMilli(record.timestamp());
        String orderingKey = record.key() == null ? null : new String(record.key(), StandardCharsets.UTF_8);
        return new ReceivedMessage(messageId(record.topic(), record.partition(), record.offset()), record.value(),
                AttributeCodec.fromNativeLenient(headers), headers.get(ReservedAttributes.CONTENT_TYPE), orderingKey,
                deliveryCount, enqueuedAt, receivedAt, receivedAt.plus(lock), headers.get(ReservedAttributes.TRACEPARENT),
                deadLetter == null ? null : DeadLetterInfo.fromAttributeValue(deadLetter), handle);
    }

    static String messageId(String topic, int partition, long offset) {
        return topic + "-" + partition + "-" + offset;
    }

    private static void add(ProducerRecord<byte[], byte[]> record, String name, String value) {
        record.headers().add(new RecordHeader(name, value.getBytes(StandardCharsets.UTF_8)));
    }
}
