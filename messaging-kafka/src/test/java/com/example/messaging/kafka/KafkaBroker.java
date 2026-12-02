package com.example.messaging.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.FeatureUpdate;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.UpdateFeaturesOptions;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.consumer.ShareConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.net.ServerSocket;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Um Kafka 4.3 (KRaft, share groups) por JVM, compartilhado pelos testes. Tópicos criados pelo teste. */
public final class KafkaBroker {

    static final String IMAGE = "apache/kafka:4.3.1";

    private static GenericContainer<?> container;
    private static String bootstrap;

    private KafkaBroker() {
    }

    public static synchronized void start() throws Exception {
        if (container != null) {
            return;
        }
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        // Porta fixa no host: o listener HOST anuncia o endereço do cliente; o PLAINTEXT interno serve ao próprio broker
        container = new GenericContainer<>(IMAGE)
                .withEnv("KAFKA_NODE_ID", "1")
                .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                .withEnv("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093,HOST://:" + port)
                .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,HOST:PLAINTEXT")
                .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
                .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://localhost:9092,HOST://localhost:" + port)
                .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")
                .withEnv("KAFKA_GROUP_SHARE_MIN_RECORD_LOCK_DURATION_MS", "1000")
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                .withEnv("KAFKA_GROUP_SHARE_MAX_DELIVERY_COUNT_LIMIT", "25")
                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                .withExposedPorts(port)
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig()
                        .withPortBindings(new com.github.dockerjava.api.model.PortBinding(
                                com.github.dockerjava.api.model.Ports.Binding.bindPort(port),
                                new com.github.dockerjava.api.model.ExposedPort(port))))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1));
        container.start();
        bootstrap = "localhost:" + port;
        // share.version=1 pelo Admin (o kafka-features.sh dentro do container não alcança o listener anunciado)
        try (Admin admin = admin()) {
            admin.updateFeatures(Map.of("share.version",
                    new FeatureUpdate((short) 1, FeatureUpdate.UpgradeType.UPGRADE)), new UpdateFeaturesOptions()).all().get();
        }
    }

    public static String logs() {
        return container.getLogs();
    }

    public static String bootstrap() {
        return bootstrap;
    }

    public static Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", bootstrap));
    }

    public static String topic(String name, int partitions) {
        try (Admin admin = admin()) {
            if (!admin.listTopics().names().get().contains(name)) {
                admin.createTopics(List.of(new NewTopic(name, partitions, (short) 1))).all().get();
            }
            // o createTopics volta antes de o metadata chegar a todos: espera o tópico aparecer no describe
            for (int i = 0; i < 50; i++) {
                try {
                    admin.describeTopics(List.of(name)).allTopicNames().get();
                    break;
                } catch (java.util.concurrent.ExecutionException e) {
                    Thread.sleep(100);
                }
            }
            return name;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static Producer<byte[], byte[]> producer() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        // tópico inexistente (sem auto-create) falha em 5 s, não em 60
        p.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");
        return new KafkaProducer<>(p);
    }

    /** Consumer de share group em modo explícito. */
    public static KafkaShareConsumer<byte[], byte[]> shareConsumer(String group) {
        return new KafkaShareConsumer<>(KafkaShareMessageReceiver.consumerConfig(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap, ConsumerConfig.GROUP_ID_CONFIG, group)));
    }

    /** Com {@code max.poll.records} escolhido pelo teste. */
    public static KafkaShareConsumer<byte[], byte[]> shareConsumer(String group, int maxPollRecords) {
        return new KafkaShareConsumer<>(KafkaShareMessageReceiver.consumerConfig(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap, ConsumerConfig.GROUP_ID_CONFIG, group,
                        "max.poll.records", String.valueOf(maxPollRecords))));
    }

    /** Config de grupo (ex.: {@code share.record.lock.duration.ms}), via Admin. */
    public static void setGroupConfig(String group, String key, String value) {
        try (Admin admin = admin()) {
            var resource = new ConfigResource(ConfigResource.Type.GROUP, group);
            admin.incrementalAlterConfigs(Map.of(resource, (Collection<AlterConfigOp>) List.of(
                    new AlterConfigOp(new ConfigEntry(key, value), AlterConfigOp.OpType.SET)))).all().get();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** Com propriedades extras do cliente (ex.: {@code max.poll.interval.ms}). */
    public static KafkaShareConsumer<byte[], byte[]> shareConsumer(String group, Map<String, String> extra) {
        Map<String, Object> config = new java.util.HashMap<>(Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ConsumerConfig.GROUP_ID_CONFIG, group));
        config.putAll(extra);
        return new KafkaShareConsumer<>(KafkaShareMessageReceiver.consumerConfig(config));
    }

    /** Grupo de teste com {@code delivery.count.limit} próprio. */
    public static void prepareGroup(String group, int lockMs, int deliveryCountLimit) {
        prepareGroup(group, lockMs);
        setGroupConfig(group, "share.delivery.count.limit", String.valueOf(deliveryCountLimit));
    }

    /** Grupo de teste: lock curto e leitura desde o início do tópico. */
    public static void prepareGroup(String group, int lockMs) {
        setGroupConfig(group, "share.record.lock.duration.ms", String.valueOf(lockMs));
        setGroupConfig(group, "share.auto.offset.reset", "earliest");
    }
}
