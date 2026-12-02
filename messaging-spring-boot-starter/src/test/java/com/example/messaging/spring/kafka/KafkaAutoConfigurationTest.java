package com.example.messaging.spring.kafka;

import com.example.messaging.MessageReceiver;
import com.example.messaging.OutgoingMessage;
import com.example.messaging.spring.Endpoints;
import com.example.messaging.spring.MessagingAutoConfiguration;
import com.example.messaging.spring.MessagingDestinations;
import com.example.messaging.spring.MessagingProperties.Endpoint;
import com.example.messaging.spring.MessagingProperties.KafkaProvider;
import com.example.messaging.spring.MessagingProperties.Options;
import com.example.messaging.spring.MessagingProperties.Type;
import org.apache.kafka.clients.consumer.MockShareConsumer;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tipo {@code kafka} sem broker: o {@code Producer} e a fábrica de consumers são da aplicação (ADR-0011). */
class KafkaAutoConfigurationTest {

    private static final String KFK = "messaging.providers.kfk.";

    private final MockProducer<byte[], byte[]> producer = new MockProducer<>(true, new Partitioner() {
        @Override
        public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
            return 0;
        }

        @Override
        public void close() {
        }

        @Override
        public void configure(Map<String, ?> configs) {
        }
    }, new ByteArraySerializer(), new ByteArraySerializer());
    private static final List<String> groups = new ArrayList<>();

    /** Como a aplicação declara: um bean com o tipo genérico completo, para o starter achar pelo tipo. */
    @Configuration(proxyBeanMethods = false)
    static class ConsumersConfig {
        @Bean
        Function<String, ShareConsumer<byte[], byte[]>> shareConsumers() {
            return group -> {
                groups.add(group);
                return new MockShareConsumer<>();
            };
        }
    }

    private ApplicationContextRunner runner() {
        groups.clear();
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MessagingAutoConfiguration.class))
                .withBean(Producer.class, () -> producer)
                .withUserConfiguration(ConsumersConfig.class)
                .withPropertyValues(KFK + "type=kafka");
    }

    @Test
    void kafkaProviderCreatesSenderAndReceiver() {
        runner().withPropertyValues("messaging.senders.pedidos.destination=pedidos")
                .run(context -> {
                    MessagingDestinations destinations = context.getBean(MessagingDestinations.class);

                    destinations.sender("pedidos").send(OutgoingMessage.ofText("x"));
                    assertThat(producer.history()).hasSize(1);
                    assertThat(producer.history().getFirst().topic()).isEqualTo("pedidos");

                    try (MessageReceiver receiver = destinations.receiver("pedidos", null,
                            new Endpoint("pedidos", "faturamento", null, null), null)) {
                        assertThat(receiver.capabilities().orderedDelivery()).isFalse();
                        assertThat(receiver.capabilities().nativeDeadLetter()).isFalse();
                        assertThat(receiver.batchesAck()).isTrue();
                    }
                    // o share group do receiver é a subscription, passado à fábrica da aplicação
                    assertThat(groups).containsExactly("faturamento");
                });
    }

    @Test
    void missingProducerBeanFailsStartup() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MessagingAutoConfiguration.class))
                .withPropertyValues(KFK + "type=kafka")
                .run(context -> assertThat(context).getFailure().rootCause()
                        .hasMessageContaining("org.apache.kafka.clients.producer.Producer"));
    }

    @Test
    void consumerPropertiesForceExplicitAcknowledgement() {
        Map<String, Object> config = KafkaProviderConnection.consumerConfig(
                Map.of("bootstrap.servers", "localhost:9092"), "faturamento");
        assertThat(config).containsEntry("share.acknowledgement.mode", "explicit")
                .containsEntry("group.id", "faturamento").containsEntry("bootstrap.servers", "localhost:9092");

        assertThatThrownBy(() -> KafkaProviderConnection.consumerConfig(
                Map.of("share.acknowledgement.mode", "implicit"), "g"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("explicit");
    }

    @Test
    void deliveryCountLimitBelowThreeFailsStartup() {
        List<String> problems = new ArrayList<>();
        Endpoints.resolve("messaging.receivers.faturamento", "kfk", new KafkaProvider(Type.KAFKA, Map.of()),
                new Endpoint("pedidos", "faturamento", null, options(2)), true, problems);

        assertThat(problems).anyMatch(p -> p.contains("delivery-count-limit") && p.contains("README"));
    }

    @Test
    void deliveryCountLimitAboveTheBrokerMaximumFailsStartup() {
        List<String> problems = new ArrayList<>();
        Endpoints.resolve("messaging.receivers.faturamento", "kfk", new KafkaProvider(Type.KAFKA, Map.of()),
                new Endpoint("pedidos", "faturamento", null, options(50)), true, problems);

        // o broker arquiva em no máximo 25: com 50 a guarda do receiver nunca dispararia
        assertThat(problems).anyMatch(p -> p.contains("delivery-count-limit") && p.contains("25"));
    }

    @Test
    void receivingNeedsAShareGroup() {
        List<String> problems = new ArrayList<>();
        Endpoints.resolve("messaging.receivers.faturamento", "kfk", new KafkaProvider(Type.KAFKA, Map.of()),
                new Endpoint("pedidos", null, null, null), true, problems);

        assertThat(problems).anyMatch(p -> p.contains("subscription") && p.contains("share group"));
    }

    @Test
    void kafkaOptionsDoNotLeakToOtherProviders() {
        List<String> problems = new ArrayList<>();
        Endpoints.resolve("messaging.receivers.x", "aws", new com.example.messaging.spring.MessagingProperties.AwsProvider(Type.AWS),
                new Endpoint("fila", null, null, options(10)), true, problems);

        assertThat(problems).anyMatch(p -> p.contains("delivery-count-limit não se aplica ao provedor aws"));
    }

    private static Options options(Integer deliveryCountLimit) {
        return new Options(null, null, null, null, null, null, null, null, Duration.ofSeconds(30), null, null, null,
                deliveryCountLimit);
    }
}
