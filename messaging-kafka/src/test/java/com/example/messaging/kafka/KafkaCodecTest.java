package com.example.messaging.kafka;

import com.example.messaging.DeadLetterInfo;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.ReceivedMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaCodecTest {

    private static final Instant RECEIVED = Instant.parse("2026-12-02T10:00:00Z");

    /** O que o broker devolve: o record enviado, com offset e contagem de entregas. */
    private static ConsumerRecord<byte[], byte[]> delivered(ProducerRecord<byte[], byte[]> sent, long offset, int deliveryCount) {
        RecordHeaders headers = new RecordHeaders();
        sent.headers().forEach(headers::add);
        return new ConsumerRecord<>("pedidos", 2, offset, 1_700_000_000_000L, TimestampType.CREATE_TIME,
                sent.key() == null ? 0 : sent.key().length, sent.value().length, sent.key(), sent.value(), headers,
                Optional.empty(), Optional.of((short) deliveryCount));
    }

    @Test
    void roundTripKeepsAttributesContentTypeAndTraceparent() {
        OutgoingMessage out = OutgoingMessage.ofText("{\"a\":1}")
                .withContentType("application/json")
                .withAttribute("tenant", "acme")
                .withTraceparent("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");

        ReceivedMessage in = KafkaCodec.fromRecord(delivered(KafkaCodec.toRecord("pedidos", out), 7, 1),
                RECEIVED, Duration.ofSeconds(30), null);

        assertEquals("{\"a\":1}", in.bodyAsString());
        assertEquals("application/json", in.contentType());
        assertEquals(Map.of("tenant", "acme"), in.attributes());
        assertEquals("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", in.traceparent());
    }

    @Test
    void orderingKeyBecomesRecordKey() {
        ProducerRecord<byte[], byte[]> record = KafkaCodec.toRecord("pedidos",
                OutgoingMessage.ofText("x").withOrderingKey("cliente-1"));
        assertArrayEquals("cliente-1".getBytes(StandardCharsets.UTF_8), record.key());
        assertNull(KafkaCodec.toRecord("pedidos", OutgoingMessage.ofText("x")).key());
    }

    @Test
    void binaryBodyWithoutContentTypeRoundTrip() {
        byte[] body = {0, 1, (byte) 0xff, (byte) 0xfe};
        ReceivedMessage in = KafkaCodec.fromRecord(
                delivered(KafkaCodec.toRecord("pedidos", OutgoingMessage.of(body)), 0, 1), RECEIVED, Duration.ofSeconds(30), null);
        assertArrayEquals(body, in.body());
        assertNull(in.contentType());
    }

    @Test
    void messageIdIsTopicPartitionOffset() {
        ReceivedMessage in = KafkaCodec.fromRecord(
                delivered(KafkaCodec.toRecord("pedidos", OutgoingMessage.ofText("x")), 42, 1), RECEIVED, Duration.ofSeconds(30), null);
        assertEquals("pedidos-2-42", in.messageId());
    }

    @Test
    void deliveryCountComesFromRecord() {
        ReceivedMessage in = KafkaCodec.fromRecord(
                delivered(KafkaCodec.toRecord("pedidos", OutgoingMessage.ofText("x")), 0, 3), RECEIVED, Duration.ofSeconds(30), null);
        assertEquals(3, in.deliveryCount().getAsInt());
    }

    @Test
    void enqueuedAtIsRecordTimestampAndLeaseIsReceivedPlusLock() {
        ReceivedMessage in = KafkaCodec.fromRecord(
                delivered(KafkaCodec.toRecord("pedidos", OutgoingMessage.ofText("x")), 0, 1), RECEIVED, Duration.ofSeconds(30), null);
        assertEquals(Instant.ofEpochMilli(1_700_000_000_000L), in.enqueuedAt());
        assertEquals(RECEIVED.plusSeconds(30), in.leaseExpiresAt());
    }

    @Test
    void deadLetterInfoRoundTrips() {
        OutgoingMessage out = OutgoingMessage.ofText("x").withDeadLetter(new DeadLetterInfo("orig-1", "delivery-count-limit"));
        ReceivedMessage in = KafkaCodec.fromRecord(
                delivered(KafkaCodec.toRecord("pedidos-dlq", out), 0, 1), RECEIVED, Duration.ofSeconds(30), null);
        assertEquals("delivery-count-limit", in.deadLetter().reason());
    }

    @Test
    void foreignHeadersWithNullValueAreIgnored() {
        RecordHeaders headers = new RecordHeaders();
        headers.add("x-foreign", null);
        headers.add("tenant", "acme".getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>("t", 0, 0, 1L, TimestampType.CREATE_TIME, 0, 1, null,
                new byte[]{1}, headers, Optional.empty(), Optional.of((short) 1));
        ReceivedMessage in = KafkaCodec.fromRecord(record, RECEIVED, Duration.ofSeconds(30), null);
        assertEquals(Map.of("tenant", "acme"), in.attributes());
    }

    @Test
    void deduplicationIdBecomesTheMessageIdOnTheCopy() {
        OutgoingMessage copy = OutgoingMessage.ofText("x").withDeduplicationId("pedidos-0-7");
        ReceivedMessage in = KafkaCodec.fromRecord(delivered(KafkaCodec.toRecord("pedidos-retry", copy), 99, 1),
                RECEIVED, Duration.ofSeconds(30), null);

        assertEquals("pedidos-0-7", in.messageId());
        assertTrue(in.attributes().isEmpty(), "o header reservado não aparece como atributo");
    }
}
