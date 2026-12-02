package com.example.messaging.loadtest;

import com.example.messaging.MessageReceiver;
import com.example.messaging.MessageSender;
import com.example.messaging.aws.SqsMessageReceiver;
import com.example.messaging.aws.SqsMessageSender;
import com.example.messaging.inbox.RetryQueue;
import com.example.messaging.jms.JmsDialect;
import com.example.messaging.kafka.KafkaMessageSender;
import com.example.messaging.kafka.KafkaShareMessageReceiver;
import com.example.messaging.jms.JmsMessageReceiver;
import com.example.messaging.jms.JmsMessageSender;
import com.example.messaging.memory.InMemoryMessaging;
import com.example.messaging.memory.InMemoryMessaging.QueueOptions;
import com.example.messaging.rabbitmq.RabbitMessageReceiver;
import com.example.messaging.rabbitmq.RabbitMessageSender;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;
import jakarta.jms.Connection;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.FeatureUpdate;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.UpdateFeaturesOptions;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Um broker por execução. Para somar um broker novo: implemente esta interface e registre em {@link #create}.
 */
interface BrokerFixture extends AutoCloseable {

    /**
     * O lado do broker de um consumer. {@code senders} e {@code receivers} devolvem instância nova a cada chamada
     * (um sender por produtor, um receiver por worker).
     */
    record Endpoints(Supplier<MessageSender> senders, Supplier<MessageReceiver> receivers, MessageSender failed,
                     MessageSender deadLetter, List<RetryQueue> retryQueues, Duration lease) {
    }

    /** Cria as filas {@code <name>-main|failed|dlq|retry} (de forma idempotente) e devolve o acesso a elas. */
    Endpoints endpoints(String name) throws Exception;

    @Override
    void close() throws Exception;

    static BrokerFixture create(String broker) throws Exception {
        return switch (broker) {
            case "inmemory" -> new InMemory();
            case "rabbit" -> new Rabbit();
            case "sqs" -> new Sqs();
            case "jms-classic" -> new JmsClassic();
            case "kafka" -> new Kafka();
            default -> throw new IllegalArgumentException("broker desconhecido: " + broker
                    + " (válidos: inmemory, rabbit, sqs, jms-classic, kafka)");
        };
    }

    /** Linha de base: sem rede; isola o custo do próprio listener. */
    final class InMemory implements BrokerFixture {

        private final InMemoryMessaging messaging = new InMemoryMessaging();

        @Override
        public Endpoints endpoints(String name) {
            Duration lease = Duration.ofSeconds(30);
            for (String q : List.of("main", "failed", "dlq", "retry")) {
                messaging.createQueue(name + "-" + q, QueueOptions.defaults().withLease(lease));
            }
            return new Endpoints(() -> messaging.queueSender(name + "-main"), () -> messaging.receiver(name + "-main"),
                    messaging.queueSender(name + "-failed"), messaging.queueSender(name + "-dlq"),
                    List.of(new RetryQueue(Duration.ofSeconds(1), messaging.queueSender(name + "-retry"))), lease);
        }

        @Override
        public void close() {
        }
    }

    /** RabbitMQ 4.1 (a imagem dos testes do adapter); filas quorum, como o contrato da inbox. */
    final class Rabbit implements BrokerFixture {

        private final GenericContainer<?> container = new GenericContainer<>("rabbitmq:4.1-management-alpine")
                .withExposedPorts(5672)
                .waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));
        private final com.rabbitmq.client.Connection connection;

        Rabbit() throws Exception {
            container.start();
            ConnectionFactory factory = new ConnectionFactory();
            factory.setHost(container.getHost());
            factory.setPort(container.getMappedPort(5672));
            connection = factory.newConnection();
        }

        @Override
        public Endpoints endpoints(String name) throws Exception {
            Duration lease = Duration.ofSeconds(30);
            try (Channel channel = connection.createChannel()) {
                for (String q : List.of("main", "failed", "dlq")) {
                    channel.queueDeclare(name + "-" + q, true, false, false, Map.of("x-queue-type", "quorum"));
                }
                // banda do retry-queues: a infraestrutura devolve ao main depois do TTL (a lib não verifica isso)
                channel.queueDeclare(name + "-retry", true, false, false, Map.of("x-queue-type", "quorum",
                        "x-message-ttl", 1000, "x-dead-letter-exchange", "",
                        "x-dead-letter-routing-key", name + "-main"));
            }
            long max = RabbitMessageSender.DEFAULT_MAX_MESSAGE_BYTES;
            return new Endpoints(() -> RabbitMessageSender.forQueue(connection, name + "-main", max),
                    () -> new RabbitMessageReceiver(connection, name + "-main", lease,
                            RabbitMessageSender.forQueue(connection, name + "-dlq", max)),
                    RabbitMessageSender.forQueue(connection, name + "-failed", max),
                    RabbitMessageSender.forQueue(connection, name + "-dlq", max),
                    List.of(new RetryQueue(Duration.ofSeconds(1),
                            RabbitMessageSender.forQueue(connection, name + "-retry", max))), lease);
        }

        @Override
        public void close() throws Exception {
            connection.close();
            container.stop();
        }
    }

    /** SQS no LocalStack (4.14.0, a última imagem que roda sem token); filas standard. */
    final class Sqs implements BrokerFixture {

        private final GenericContainer<?> container = new GenericContainer<>("localstack/localstack:4.14.0")
                .withEnv("SERVICES", "sqs")
                .withExposedPorts(4566)
                .waitingFor(Wait.forLogMessage(".*Ready\\.\\n", 1));
        private final SqsClient sqs;

        Sqs() {
            container.start();
            URI endpoint = URI.create("http://" + container.getHost() + ":" + container.getMappedPort(4566));
            sqs = SqsClient.builder().region(Region.US_EAST_1).endpointOverride(endpoint)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                    // read timeout acima dos 20 s do long poll
                    .httpClientBuilder(ApacheHttpClient.builder().socketTimeout(Duration.ofSeconds(30))).build();
        }

        private String queue(String name) {
            return sqs.createQueue(b -> b.queueName(name)
                    .attributes(Map.of(QueueAttributeName.VISIBILITY_TIMEOUT, "30"))).queueUrl();
        }

        @Override
        public Endpoints endpoints(String name) {
            String main = queue(name + "-main");
            String failed = queue(name + "-failed");
            String dlq = queue(name + "-dlq");
            String retry = queue(name + "-retry");
            return new Endpoints(() -> new SqsMessageSender(sqs, main), () -> new SqsMessageReceiver(sqs, main),
                    new SqsMessageSender(sqs, failed), new SqsMessageSender(sqs, dlq),
                    List.of(new RetryQueue(Duration.ofSeconds(1), new SqsMessageSender(sqs, retry))),
                    Duration.ofSeconds(30));
        }

        @Override
        public void close() {
            sqs.close();
            container.stop();
        }
    }

    /** ActiveMQ Classic com {@code schedulerSupport} (atraso do nível 2 por cópia agendada), como o contrato. */
    final class JmsClassic implements BrokerFixture {

        private static final JmsDialect DIALECT = JmsDialect.ACTIVEMQ_CLASSIC;

        private final GenericContainer<?> container = new GenericContainer<>("apache/activemq-classic:6.2.0")
                .withExposedPorts(61616)
                .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("sh"))
                .withCommand("-c", "sed -i 's/brokerName=\"localhost\"/brokerName=\"localhost\" schedulerSupport=\"true\"/'"
                        + " /opt/apache-activemq/conf/activemq.xml && exec /opt/apache-activemq/bin/activemq console")
                .waitingFor(Wait.forLogMessage(".*Apache ActiveMQ .* started.*", 1));
        private final Connection connection;

        JmsClassic() throws Exception {
            container.start();
            connection = new ActiveMQConnectionFactory(
                    "tcp://" + container.getHost() + ":" + container.getMappedPort(61616))
                    .createConnection("admin", "admin");
            connection.start();
        }

        /** Auto-create do Classic: abrir e fechar um consumer cria a fila. */
        private String queue(String name) throws Exception {
            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            session.createConsumer(session.createQueue(name)).close();
            session.close();
            return name;
        }

        @Override
        public Endpoints endpoints(String name) throws Exception {
            Duration lease = Duration.ofSeconds(30);
            String main = queue(name + "-main");
            String failed = queue(name + "-failed");
            String dlq = queue(name + "-dlq");
            String retry = queue(name + "-retry");
            long max = JmsMessageSender.DEFAULT_MAX_MESSAGE_BYTES;
            return new Endpoints(() -> JmsMessageSender.forQueue(connection, DIALECT, main, max),
                    () -> new JmsMessageReceiver(connection, DIALECT, main, lease, 10,
                            JmsMessageReceiver.Redelivery.SCHEDULED, null),
                    JmsMessageSender.forQueue(connection, DIALECT, failed, max),
                    JmsMessageSender.forQueue(connection, DIALECT, dlq, max),
                    List.of(new RetryQueue(Duration.ofSeconds(1),
                            JmsMessageSender.forQueue(connection, DIALECT, retry, max))), lease);
        }

        @Override
        public void close() throws Exception {
            connection.close();
            container.stop();
        }
    }

    /**
     * Apache Kafka 4.3 por share groups (KRaft, nó único). O grupo principal usa o limite de entregas padrão (5); os de
     * {@code failed}, {@code dlq} e {@code retry}, o máximo do broker (25), porque a faixa de retry e os passes devolvem
     * com {@code nack(0)}. A faixa de retry roda um {@code DelayRelay}: o Kafka não devolve a mensagem sozinho.
     */
    final class Kafka implements BrokerFixture {

        private static final int MAX_LIMIT = 25;

        private final GenericContainer<?> container;
        private final String bootstrap;
        private final Producer<byte[], byte[]> producer;

        Kafka() throws Exception {
            int port;
            try (java.net.ServerSocket socket = new java.net.ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            // porta fixa no host: o listener HOST anuncia o endereço do cliente; o PLAINTEXT interno serve ao broker
            container = new GenericContainer<>("apache/kafka:4.3.1")
                    .withEnv("KAFKA_NODE_ID", "1")
                    .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
                    .withEnv("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093,HOST://:" + port)
                    .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://localhost:9092,HOST://localhost:" + port)
                    .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
                    .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,HOST:PLAINTEXT")
                    .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
                    .withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
                    .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                    .withEnv("KAFKA_GROUP_SHARE_MAX_DELIVERY_COUNT_LIMIT", String.valueOf(MAX_LIMIT))
                    .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
                    .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")
                    .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                    .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                    .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                    .withExposedPorts(port)
                    .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withPortBindings(
                            new com.github.dockerjava.api.model.PortBinding(
                                    com.github.dockerjava.api.model.Ports.Binding.bindPort(port),
                                    new com.github.dockerjava.api.model.ExposedPort(port))))
                    .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1));
            container.start();
            bootstrap = "localhost:" + port;
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                admin.updateFeatures(Map.of("share.version",
                        new FeatureUpdate((short) 1, FeatureUpdate.UpgradeType.UPGRADE)), new UpdateFeaturesOptions())
                        .all().get();
            }
            producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                    "key.serializer", ByteArraySerializer.class.getName(),
                    "value.serializer", ByteArraySerializer.class.getName(), "linger.ms", "5"));
        }

        @Override
        public Endpoints endpoints(String name) throws Exception {
            Duration lease = Duration.ofSeconds(30);
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                List<NewTopic> topics = new ArrayList<>();
                for (String q : List.of("main", "failed", "dlq", "retry")) {
                    topics.add(new NewTopic(name + "-" + q, 3, (short) 1));
                }
                admin.createTopics(topics).all().get();
                Map<ConfigResource, Collection<AlterConfigOp>> configs = new HashMap<>();
                for (String q : List.of("main", "failed", "dlq", "retry")) {
                    List<AlterConfigOp> ops = new ArrayList<>(List.of(set("share.record.lock.duration.ms", "30000"),
                            set("share.auto.offset.reset", "earliest")));
                    if (!q.equals("main")) {
                        ops.add(set("share.delivery.count.limit", String.valueOf(MAX_LIMIT)));
                    }
                    configs.put(new ConfigResource(ConfigResource.Type.GROUP, group(name, q)), ops);
                }
                admin.incrementalAlterConfigs(configs).all().get();
            }
            long max = KafkaMessageSender.DEFAULT_MAX_MESSAGE_BYTES;
            Supplier<MessageSender> main = () -> KafkaMessageSender.forTopic(producer, name + "-main", max);
            return new Endpoints(main,
                    () -> receiver(name, "main", 5, KafkaMessageSender.forTopic(producer, name + "-dlq", max)),
                    KafkaMessageSender.forTopic(producer, name + "-failed", max),
                    KafkaMessageSender.forTopic(producer, name + "-dlq", max),
                    List.of(new RetryQueue(Duration.ofSeconds(1),
                            KafkaMessageSender.forTopic(producer, name + "-retry", max),
                            new RetryQueue.Relay(() -> receiver(name, "retry", MAX_LIMIT, null), main.get()))), lease);
        }

        private static AlterConfigOp set(String key, String value) {
            return new AlterConfigOp(new ConfigEntry(key, value), AlterConfigOp.OpType.SET);
        }

        private static String group(String name, String queue) {
            return name + "-" + queue + "-g";
        }

        private MessageReceiver receiver(String name, String queue, int limit, MessageSender deadLetter) {
            Map<String, Object> config = new HashMap<>(Map.of("bootstrap.servers", bootstrap, "group.id", group(name, queue)));
            return new KafkaShareMessageReceiver(new KafkaShareConsumer<>(KafkaShareMessageReceiver.consumerConfig(config)),
                    name + "-" + queue, Duration.ofSeconds(30), limit, deadLetter);
        }

        @Override
        public void close() {
            producer.close(Duration.ofSeconds(5));
            container.stop();
        }
    }
}
