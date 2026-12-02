package com.example.messaging.aws;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SqsMessageReceiverTest {

    private static final String QUEUE = "https://sqs.local/000000000000/fila";

    /** SqsClient que conta {@code GetQueueAttributes}; a partir da chamada {@code failFrom}, a chamada falha. */
    private static SqsClient client(AtomicInteger attributeCalls, int failFrom) {
        return (SqsClient) Proxy.newProxyInstance(SqsMessageReceiverTest.class.getClassLoader(),
                new Class<?>[]{SqsClient.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "getQueueAttributes" -> {
                        if (attributeCalls.incrementAndGet() >= failFrom) {
                            throw SdkClientException.create("sem rede");
                        }
                        yield GetQueueAttributesResponse.builder()
                                .attributes(Map.of(QueueAttributeName.VISIBILITY_TIMEOUT, "30")).build();
                    }
                    case "receiveMessage" -> ReceiveMessageResponse.builder().build();
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    @Test
    void visibilityTimeoutIsReadOncePerTtl() {
        var calls = new AtomicInteger();
        try (var receiver = new SqsMessageReceiver(client(calls, Integer.MAX_VALUE), QUEUE, null,
                Duration.ofMinutes(5))) {
            receiver.receive(1, Duration.ZERO);
            receiver.receive(1, Duration.ZERO);

            assertEquals(1, calls.get());
        }
    }

    @Test
    void visibilityTimeoutIsReadAgainAfterTheTtl() {
        var calls = new AtomicInteger();
        try (var receiver = new SqsMessageReceiver(client(calls, Integer.MAX_VALUE), QUEUE, null, Duration.ZERO)) {
            receiver.receive(1, Duration.ZERO);
            receiver.receive(1, Duration.ZERO);

            assertEquals(2, calls.get());
        }
    }

    @Test
    void aFailedRefreshKeepsTheLastKnownValue() {
        var calls = new AtomicInteger();
        try (var receiver = new SqsMessageReceiver(client(calls, 2), QUEUE, null, Duration.ZERO)) {
            receiver.receive(1, Duration.ZERO);

            assertDoesNotThrow(() -> receiver.receive(1, Duration.ZERO));
            assertEquals(2, calls.get());
        }
    }
}
