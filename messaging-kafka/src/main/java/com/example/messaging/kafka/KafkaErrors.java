package com.example.messaging.kafka;

import com.example.messaging.AccessDeniedException;
import com.example.messaging.DestinationNotFoundException;
import com.example.messaging.LeaseExpiredException;
import com.example.messaging.MessageTooLargeException;
import com.example.messaging.MessagingException;
import com.example.messaging.ThrottledException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidRecordStateException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.ThrottlingQuotaExceededException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.util.concurrent.ExecutionException;

/** Converte erros do {@code kafka-clients} nas exceções da lib (ADR-0007, ADR-0012). */
final class KafkaErrors {

    static final String PROVIDER = "kafka";

    private KafkaErrors() {
    }

    /** Desembrulha {@link ExecutionException} (futures do producer) e traduz a causa. */
    static MessagingException translate(String destination, Throwable error) {
        Throwable cause = error instanceof ExecutionException && error.getCause() != null ? error.getCause() : error;
        String message = destination + ": " + cause.getMessage();
        return switch (cause) {
            case UnknownTopicOrPartitionException e -> new DestinationNotFoundException(PROVIDER, message, e);
            // TopicAuthorizationException e GroupAuthorizationException
            case AuthorizationException e -> new AccessDeniedException(PROVIDER, message, e);
            case RecordTooLargeException e -> new MessageTooLargeException(PROVIDER, message, e);
            case ThrottlingQuotaExceededException e -> new ThrottledException(PROVIDER, message, e);
            // ack de record cujo lock venceu (F10)
            case InvalidRecordStateException e -> new LeaseExpiredException(PROVIDER, message, e);
            // sem auto-create, o producer espera o max.block.ms e desiste com esta mensagem
            case TimeoutException e when e.getMessage() != null && e.getMessage().contains("not present in metadata") ->
                    new DestinationNotFoundException(PROVIDER, message, e);
            default -> new MessagingException(PROVIDER, message, cause, cause instanceof RetriableException);
        };
    }
}
