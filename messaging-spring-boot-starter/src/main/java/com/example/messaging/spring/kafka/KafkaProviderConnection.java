package com.example.messaging.spring.kafka;

import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.kafka.KafkaMessageSender;
import com.example.messaging.kafka.KafkaShareMessageReceiver;
import com.example.messaging.spring.ClientBeans;
import com.example.messaging.spring.MessagingProperties;
import com.example.messaging.spring.MessagingProperties.KafkaProvider;
import com.example.messaging.spring.ProviderConnection;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.core.ResolvableType;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/**
 * Kafka por share groups (ADR-0012). O {@link Producer} é um bean da aplicação (ADR-0011), compartilhado pelos
 * senders e nunca fechado aqui. O consumer é stateful, um por receiver: vem da {@code Function<String,
 * ShareConsumer<byte[], byte[]>>} da aplicação (o argumento é o share group) ou é criado a partir de
 * {@code messaging.providers.<n>.consumer}, com {@code share.acknowledgement.mode=explicit} forçado e o
 * {@code group.id} = {@code subscription}.
 */
public final class KafkaProviderConnection implements ProviderConnection {

    private final Producer<byte[], byte[]> producer;
    private final Function<String, ShareConsumer<byte[], byte[]>> consumers;
    private final Map<String, String> consumerProperties;
    /** Para o {@code checkAccess} dos receivers; só existe com as propriedades do cliente. */
    private final Admin admin;

    @SuppressWarnings("unchecked")
    public KafkaProviderConnection(String providerName, KafkaProvider provider, ListableBeanFactory beans) {
        this.producer = ClientBeans.require(beans, Producer.class, providerName);
        ResolvableType type = ResolvableType.forClassWithGenerics(Function.class, ResolvableType.forClass(String.class),
                ResolvableType.forClassWithGenerics(ShareConsumer.class, byte[].class, byte[].class));
        this.consumers = (Function<String, ShareConsumer<byte[], byte[]>>) beans.getBeanProvider(type).getIfAvailable();
        this.consumerProperties = provider.consumer();
        this.admin = consumers == null && consumerProperties.containsKey("bootstrap.servers")
                ? Admin.create(new HashMap<String, Object>(consumerProperties)) : null;
    }

    /**
     * A configuração de um consumer: as propriedades do cliente, o {@code group.id} e o ack explícito.
     *
     * @throws IllegalArgumentException {@code share.acknowledgement.mode} diferente de {@code explicit}
     */
    public static Map<String, Object> consumerConfig(Map<String, String> properties, String group) {
        Map<String, Object> config = new HashMap<>(properties);
        config.put("group.id", group);
        return KafkaShareMessageReceiver.consumerConfig(config);
    }

    @Override
    public MessageSender sender(String name, MessagingProperties.Destination destination) {
        long max = destination.maxMessageBytes() != null
                ? destination.maxMessageBytes() : KafkaMessageSender.DEFAULT_MAX_MESSAGE_BYTES;
        return KafkaMessageSender.forTopic(producer, destination.topic(), max);
    }

    /** A subscription é o share group; o tópico, o do destino. */
    @Override
    public MessageReceiver receiver(String name, MessagingProperties.Destination destination, MessageSender deadLetterSender) {
        String group = destination.subscription();
        ShareConsumer<byte[], byte[]> consumer = consumers != null ? consumers.apply(group)
                : new KafkaShareConsumer<>(consumerConfig(consumerProperties, group));
        KafkaShareMessageReceiver receiver = new KafkaShareMessageReceiver(consumer, destination.topic(),
                destination.lease() != null ? destination.lease() : KafkaShareMessageReceiver.DEFAULT_LOCK_DURATION,
                destination.deliveryCountLimit() != null ? destination.deliveryCountLimit()
                        : KafkaShareMessageReceiver.DEFAULT_DELIVERY_COUNT_LIMIT,
                deadLetterSender);
        return admin != null ? receiver.withAdmin(admin, group) : receiver;
    }

    @Override
    public void close() {
        if (admin != null) {
            admin.close(Duration.ofSeconds(5));
        }
    }
}
