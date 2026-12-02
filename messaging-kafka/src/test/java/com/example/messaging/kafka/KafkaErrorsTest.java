package com.example.messaging.kafka;

import com.example.messaging.AccessDeniedException;
import com.example.messaging.DestinationNotFoundException;
import com.example.messaging.LeaseExpiredException;
import com.example.messaging.MessageTooLargeException;
import com.example.messaging.MessagingException;
import com.example.messaging.ThrottledException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.InvalidRecordStateException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KafkaErrorsTest {

    @Test
    void translatesUnknownTopicToDestinationNotFound() {
        assertInstanceOf(DestinationNotFoundException.class,
                KafkaErrors.translate("pedidos", new UnknownTopicOrPartitionException("x")));
    }

    @Test
    void translatesAuthorizationToAccessDenied() {
        assertInstanceOf(AccessDeniedException.class,
                KafkaErrors.translate("pedidos", new TopicAuthorizationException(Set.of("pedidos"))));
        assertInstanceOf(AccessDeniedException.class,
                KafkaErrors.translate("pedidos", new GroupAuthorizationException("g")));
    }

    @Test
    void translatesRecordTooLargeToMessageTooLarge() {
        assertInstanceOf(MessageTooLargeException.class, KafkaErrors.translate("pedidos", new RecordTooLargeException("x")));
    }

    @Test
    void translatesThrottlingToThrottled() {
        assertInstanceOf(ThrottledException.class,
                KafkaErrors.translate("pedidos", new ThrottlingQuotaExceededException(100, "x")));
    }

    @Test
    void translatesInvalidRecordStateToLeaseExpired() {
        assertInstanceOf(LeaseExpiredException.class, KafkaErrors.translate("pedidos", new InvalidRecordStateException("x")));
    }

    @Test
    void unwrapsExecutionException() {
        MessagingException e = KafkaErrors.translate("pedidos",
                new ExecutionException(new UnknownTopicOrPartitionException("x")));
        assertInstanceOf(DestinationNotFoundException.class, e);
        assertInstanceOf(UnknownTopicOrPartitionException.class, e.getCause());
    }

    @Test
    void otherErrorsKeepCauseAndRetryableFollowsKafka() {
        MessagingException timeout = KafkaErrors.translate("pedidos", new TimeoutException("x"));
        assertEquals("kafka", timeout.provider());
        assertTrue(timeout.retryable());
        assertFalse(KafkaErrors.translate("pedidos", new IllegalStateException("x")).retryable());
    }

    @Test
    void translatesTopicNotInMetadataTimeoutToDestinationNotFound() {
        // com auto-create desligado o producer só descobre que o tópico não existe quando o max.block.ms vence
        assertInstanceOf(DestinationNotFoundException.class, KafkaErrors.translate("nao-existe",
                new TimeoutException("Topic nao-existe not present in metadata after 5000 ms.")));
    }
}
