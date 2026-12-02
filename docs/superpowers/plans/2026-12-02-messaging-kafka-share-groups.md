# messaging-kafka (share groups) e virtual threads — plano de implementação

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** consumir e publicar Kafka (share groups, KIP-932) pelo `MessageSender`/`MessageReceiver`, com a inbox completa, retry persistente por `DelayRelay` e virtual threads configuráveis na inbox.

**Architecture:** um módulo novo, `messaging-kafka`, segue o desenho do `messaging-rabbitmq`: codec, tradutor de erros, sender e receiver, com lock por receiver e lease controlado pela lib. O `messaging-inbox` ganha `DelayRelay` (genérico) e `ThreadKind`. O starter ganha o provider `kafka`.

**Tech Stack:** Java 21, Maven, `org.apache.kafka:kafka-clients` 4.3.1 (≥ 4.2; já no `~/.m2`), Testcontainers 2.0.5 com `apache/kafka:4.3.1`, JUnit 5.12, Spring Boot 4.

**Spec:** [`docs/superpowers/specs/2026-12-02-messaging-kafka-share-groups-design.md`](../specs/2026-12-02-messaging-kafka-share-groups-design.md). Leia o spec inteiro antes da Task 1.

## Pré-requisito (do usuário, antes de começar)

O working tree tem 16 arquivos modificados sem commit (`LeaseKeeper`, `MessageReceiver`, `Worker`, receivers JMS/Rabbit/SQS/PubSub). O executor **não** mexe neles: confirma com `git status` que estão commitados ou guardados, e cria o branch `feat/messaging-kafka` a partir do `HEAD` resultante. Se ainda houver modificações, pare e pergunte.

## Global Constraints

- Java 21. O core continua só JDK. O adapter não depende de Spring.
- Sem Spring Kafka (ADR-0001: SDK oficial). Cliente: `kafka-clients` 4.3.1, propriedade `kafka-clients.version` no pom pai.
- Ambiente-alvo: Confluent ou Apache Kafka 4.2+. MSK fora do escopo.
- `share.acknowledgement.mode=explicit` sempre; o receiver recusa outro valor na construção.
- Capabilities do receiver: `delayedRedelivery=false`, `maxRedeliveryDelay=Duration.ZERO`, `nativeDeadLetter=false`, `orderedDelivery=false`, `publisherDeduplication=false`, `reportsLeaseExpiredOnAck=true` (confirmar no spike). `batchesAck()=true`.
- `messageId` = `topic + "-" + partition + "-" + offset`.
- Padrões: lock 30 s (`DEFAULT_LOCK_DURATION`), `delivery-count-limit` 5 (`DEFAULT_DELIVERY_COUNT_LIMIT`), `maxMessageBytes` do sender 1 MiB (`DEFAULT_MAX_MESSAGE_BYTES = 1024 * 1024`), timeout de envio 30 s (`DEFAULT_SEND_TIMEOUT`).
- Motivo do dead letter por limite de entregas: exatamente `"delivery-count-limit"`.
- `ConsumerSettings.threads` padrão `PLATFORM`. O `passScheduler` e o `DelayRelay` ficam sempre em platform.
- Testes com broker: `@Testcontainers(disabledWithoutDocker = true)`, como os do Rabbit.
- Commits em inglês, Conventional Commits. Docs e comentários seguem o idioma do arquivo vizinho (pt_BR nos READMEs e ADRs, inglês no javadoc da inbox).
- Não criar tópicos em código de produção. Testes criam com `Admin`.

## Review Focus

1. **`nack` na última entrega de um receiver sem sender de DLQ** (o que lê a própria DLQ ou a `failed`): o esperado é `RELEASE` + log ERROR, nunca uma exceção que derrube o passe de nível 3. Teste: Task 5, `nackOnLastDeliveryWithoutDeadLetterSenderReleases`.
2. **`ack` vindo de outra thread enquanto um `receive` está bloqueado no `poll`** (lanes da inbox, `keepAlive`): o ack não pode se perder nem estourar `ConcurrentModificationException`. Teste: Task 4, `ackFromAnotherThreadDuringReceiveIsSent`.
3. **`DelayRelay` recebendo uma mensagem já vencida** (`enqueuedAt + delay` no passado, por exemplo depois de uma queda longa): encaminha na hora, sem `keepAlive`. Teste: Task 7, `overdueMessageIsForwardedImmediately`.
4. **`sendAll` com uma mensagem grande demais no meio do lote**: as outras são enviadas e a falha volta na posição certa. Teste: Task 3, `sendAllReportsTooLargeAtItsPosition`.
5. **Rebalance ou `close` com mensagens pendentes de ack**: o ack posterior lança `LeaseExpiredException`, não `IllegalStateException` do cliente. Teste: Task 4, `ackAfterCloseOfConsumerFailsWithLeaseExpired`.

---

### Task 1: Esqueleto do módulo e spike dos share groups

**Files:**
- Create: `messaging-kafka/pom.xml` (espelho do `messaging-rabbitmq/pom.xml`: `messaging-core`, `kafka-clients`; testes: `messaging-testkit`, `messaging-inbox` + test-jar, `testcontainers-junit-jupiter`, `testcontainers-kafka`)
- Modify: `pom.xml` (`<module>messaging-kafka</module>` depois de `messaging-rabbitmq`; propriedade `kafka-clients.version`; `dependencyManagement` do `kafka-clients` e do `testcontainers-kafka`), `messaging-bom/pom.xml`
- Create: `messaging-kafka/src/test/java/com/example/messaging/kafka/KafkaBroker.java` (fixture estática, como `RabbitMq.java`: `start()`, `bootstrap()`, `topic(String name, int partitions)`, `shareConsumer(String group)`, `producer()`, `setGroupConfig(String group, String key, String value)` via `Admin.incrementalAlterConfigs` no recurso `GROUP`)
- Create: `messaging-kafka/src/test/java/com/example/messaging/kafka/ShareGroupSpikeTest.java` (descartável, `@Disabled` depois do spike)
- Create: `docs/spikes/f10-kafka-share-groups.md`

**Interfaces:**
- Produces: `KafkaBroker` (usada pelas Tasks 4–5 e 10). Grupo de teste com `group.share.record.lock.duration.ms` baixo (2000) e `share.auto.offset.reset=earliest`.

- [ ] **Step 1:** subir o `apache/kafka:4.3.1` em KRaft pelo `KafkaBroker` e habilitar share groups (feature `share.version=1`, ou o que o 4.3 exigir). Rodar `mvn -pl messaging-kafka -am test -Dtest=ShareGroupSpikeTest`. Esperado: container sobe e um `KafkaShareConsumer` recebe um record.
- [ ] **Step 2:** um teste por pergunta do spec, com `assert` sobre o comportamento observado:
  1. `ackAfterLockExpiredReturnsError`: `ACCEPT` depois do lock vencido. Que exceção volta, e por onde (`commitSync()` → `Map<TopicIdPartition, Optional<KafkaException>>` ou callback)?
  2. `renewExtendsLock`: `RENEW` em modo explícito impede a reentrega depois do lock.
  3. `firstDeliveryCountIsOne`.
  4. (o Step 1 já cobre a habilitação)
  5. `pollWithUnackedRecordsInExplicitMode`: o que o `poll` faz com records do poll anterior sem ack.
  6. `renewHoldsManyLocksFor15Minutes`: segurar `group.share.partition.max.record.locks` (padrão do broker) records com `RENEW`. Basta medir com o limite reduzido e lock de 2 s por 30 s; não rodar 15 min.
- [ ] **Step 3:** escrever `docs/spikes/f10-kafka-share-groups.md` no formato de `docs/spikes/f9-rabbitmq.md`: pergunta, observado, consequência no design.
- [ ] **Step 4 (gate):** se (1) o ack com lock vencido passar em silêncio, (2) o `RENEW` não funcionar, ou (5) o `poll` impedir um receiver thread-safe sem `RELEASE` implícito, **pare e reporte ao usuário antes da Task 4**. Os demais resultados só ajustam detalhes, registrados no spike.
- [ ] **Step 5:** commit: `test(kafka): spike de share groups e esqueleto do módulo`.

### Task 2: `KafkaCodec` e `KafkaErrors`

**Files:**
- Create: `messaging-kafka/src/main/java/com/example/messaging/kafka/KafkaCodec.java`, `KafkaErrors.java`
- Test: `messaging-kafka/src/test/java/com/example/messaging/kafka/KafkaCodecTest.java`, `KafkaErrorsTest.java`

**Interfaces:**
- Produces:
  - `static ProducerRecord<byte[], byte[]> KafkaCodec.toRecord(String topic, OutgoingMessage message)`: key = `orderingKey` em UTF-8 (ou `null`); atributos, `contentType` e `traceparent` em headers, pelas mesmas regras de `RabbitCodec` (`AttributeCodec`, `ReservedAttributes`).
  - `static ReceivedMessage KafkaCodec.fromRecord(ConsumerRecord<byte[], byte[]> record, Instant receivedAt, Duration lock, Object handle)`: `deliveryCount` = `record.deliveryCount()`, `enqueuedAt` = `record.timestamp()`, `leaseExpiresAt` = `receivedAt + lock`.
  - `static MessagingException KafkaErrors.translate(String destination, Throwable error)`: `UnknownTopicOrPartitionException` → `DestinationNotFoundException`; `TopicAuthorizationException`/`GroupAuthorizationException` → `AccessDeniedException`; `RecordTooLargeException` → `MessageTooLargeException`; `ThrottlingQuotaExceededException` → `ThrottledException`; `InvalidRecordStateException` (ou o que o spike mostrou) → `LeaseExpiredException`; o resto → `MessagingException`. Desembrulha `ExecutionException`/`KafkaException` com `cause`.

- [ ] **Step 1:** testes: `roundTripKeepsAttributesContentTypeAndTraceparent`, `orderingKeyBecomesRecordKey`, `binaryBodyWithoutContentTypeRoundTrip`, `messageIdIsTopicPartitionOffset`, `deliveryCountComesFromRecord`, e um caso por linha do mapeamento de erros (`translatesUnknownTopicToDestinationNotFound` etc.), incluindo `unwrapsExecutionException`.
- [ ] **Step 2:** `mvn -pl messaging-kafka test`. Esperado: FAIL de compilação.
- [ ] **Step 3:** implementar.
- [ ] **Step 4:** `mvn -pl messaging-kafka test`. Esperado: PASS.
- [ ] **Step 5:** commit: `feat(kafka): codec de headers e tradução de erros`.

### Task 3: `KafkaMessageSender`

**Files:**
- Create: `messaging-kafka/src/main/java/com/example/messaging/kafka/KafkaMessageSender.java`
- Test: `messaging-kafka/src/test/java/com/example/messaging/kafka/KafkaMessageSenderTest.java` (com `MockProducer`)

**Interfaces:**
- Consumes: `KafkaCodec.toRecord`, `KafkaErrors.translate`.
- Produces:
  - `public static KafkaMessageSender forTopic(Producer<byte[], byte[]> producer, String topic, long maxMessageBytes)`
  - `public KafkaMessageSender withSendTimeout(Duration timeout)`
  - constantes `DEFAULT_MAX_MESSAGE_BYTES`, `DEFAULT_SEND_TIMEOUT`
  - `send` = `producer.send(record).get(timeout)`. `sendAll` envia todos antes de esperar cada future e devolve as falhas por posição. `checkAccess` = `partitionsFor(topic)`. `close()` não fecha o producer (ADR-0011).
  - Tamanho validado antes de enviar (corpo + headers + key), lançando `MessageTooLargeException` como o `RabbitMessageSender`.

- [ ] **Step 1:** testes: `sendReturnsMessageIdOfTopicPartitionOffset`, `tooLargeMessageIsRejectedBeforeSending`, `sendAllReportsTooLargeAtItsPosition` (Review Focus 4: 3 mensagens, a do meio grande; as posições 0 e 2 chegam ao `MockProducer.history()`, e `failures` tem só a chave 1), `sendTimeoutBecomesMessagingException`, `closeDoesNotCloseTheProducer`.
- [ ] **Step 2:** rodar e ver falhar.
- [ ] **Step 3:** implementar.
- [ ] **Step 4:** `mvn -pl messaging-kafka test`. Esperado: PASS.
- [ ] **Step 5:** commit: `feat(kafka): sender sobre KafkaProducer`.

### Task 4: `KafkaShareMessageReceiver`

**Files:**
- Create: `messaging-kafka/src/main/java/com/example/messaging/kafka/KafkaShareMessageReceiver.java`
- Test: `messaging-kafka/src/test/java/com/example/messaging/kafka/KafkaShareMessageReceiverTest.java` (`MockShareConsumer` se o `kafka-clients` tiver; senão `KafkaBroker`)

**Interfaces:**
- Consumes: `KafkaCodec.fromRecord`, `KafkaErrors.translate`, `LeaseKeeper` e `ExpiryTimer` do `spi` (como o Rabbit).
- Produces:
  - `public KafkaShareMessageReceiver(ShareConsumer<byte[], byte[]> consumer, String topic, Duration lockDuration, int deliveryCountLimit, MessageSender deadLetterSender)` (`deadLetterSender` pode ser `null`)
  - `public KafkaShareMessageReceiver(ShareConsumer<byte[], byte[]> consumer, String topic)` = padrões, sem DLQ
  - `public int deliveryCountLimit()`
  - O receiver **é dono** do consumer: faz `subscribe(List.of(topic))` na construção e `close()` fecha o consumer (stateful, um por receiver; spec, "Starter").
  - Lock de `ReentrantLock` em volta de todo acesso ao consumer. `ack`/`nack`/`extendLease` só enfileiram (`ACCEPT`/`RELEASE`/`RENEW`); a fila é aplicada no próximo `receive` ou no `ackAll` (`commitSync`). Época incrementada em `close` e no `onPartitionsRevoked`, se o share consumer expuser; ack de época antiga → `LeaseExpiredException`.
  - `nack(message, delay)` com `delay > 0` → `IllegalArgumentException` (como o Rabbit). `deadLetter` = `deadLetterSender.send(cópia)` + `ACCEPT`; sem sender → `IllegalStateException`.
  - Comportamento do `receive` com pendentes: o que o spike (5) decidiu.

- [ ] **Step 1:** testes: `receiveMapsRecords`, `ackSendsAccept`, `nackSendsRelease`, `nackWithDelayIsRejected`, `extendLeaseSendsRenew`, `deadLetterCopiesAndAccepts`, `ackFromAnotherThreadDuringReceiveIsSent` (Review Focus 2: `receive` bloqueado em outra thread; o `ack` chega ao consumer no próximo poll, sem exceção), `ackAfterCloseOfConsumerFailsWithLeaseExpired` (Review Focus 5), `implicitAcknowledgementModeIsRejected`, `capabilitiesMatchGlobalConstraints`.
- [ ] **Step 2:** rodar e ver falhar.
- [ ] **Step 3:** implementar.
- [ ] **Step 4:** `mvn -pl messaging-kafka test`. Esperado: PASS.
- [ ] **Step 5:** commit: `feat(kafka): receiver por share group com lease controlado pela lib`.

### Task 5: Proteção do limite de entregas

**Files:**
- Modify: `messaging-kafka/src/main/java/com/example/messaging/kafka/KafkaShareMessageReceiver.java`
- Test: `KafkaShareMessageReceiverTest.java`

**Interfaces:**
- Produces: `nack` numa mensagem com `deliveryCount >= deliveryCountLimit` vira `deadLetter(message, "delivery-count-limit")` quando há sender de DLQ. Sem sender: `RELEASE` + log ERROR com `messageId` e o limite. Ao entregar uma mensagem com `deliveryCount == deliveryCountLimit`, log WARNING uma vez por receiver. A métrica fica com o starter (Task 9), pelo `deliveryCount` do `ReceivedMessage`.

- [ ] **Step 1:** testes: `nackOnLastDeliveryGoesToDeadLetterWithReason` (a cópia na DLQ tem o motivo `delivery-count-limit` no `DeadLetterInfo`), `nackBeforeLastDeliveryReleases`, `nackOnLastDeliveryWithoutDeadLetterSenderReleases` (Review Focus 1: não lança).
- [ ] **Step 2:** rodar e ver falhar.
- [ ] **Step 3:** implementar.
- [ ] **Step 4:** `mvn -pl messaging-kafka test`. Esperado: PASS.
- [ ] **Step 5:** commit: `feat(kafka): nack na última entrega vira dead letter`.

### Task 6: Contratos com broker

**Files:**
- Create: `messaging-kafka/src/test/java/com/example/messaging/kafka/KafkaContractTest.java` (`extends MessagingContract`), `KafkaInboxContractTest.java` (`extends InboxContract`)

**Interfaces:**
- Consumes: `KafkaBroker`, sender e receiver das Tasks 3–5.
- Tópicos: `contract`, `contract-dlq`, `nao-existe` (não criado); inbox: `inbox-main`, `inbox-failed`, `inbox-dlq`, `inbox-retry`. Lock de 2 s no contrato e 5 s na inbox, como no Rabbit. `delivery-count-limit` 50 nos grupos de DLQ e `failed`.

- [ ] **Step 1:** escrever os dois testes, espelhando `RabbitMqContractTest`/`RabbitMqInboxContractTest`. Testes de ordem e de atraso são pulados pelas capabilities. Os que deixam mensagem pendente entre receives seguem o que o spike (5) decidiu; liste no javadoc da classe os pulados e por quê.
- [ ] **Step 2:** `mvn -pl messaging-kafka verify`. Esperado: PASS com Docker (os testes pulados aparecem como skipped, não como failed).
- [ ] **Step 3:** commit: `test(kafka): contrato do core e da inbox contra Kafka 4.3`.

### Task 7: `DelayRelay` na inbox

**Files:**
- Create: `messaging-inbox/src/main/java/com/example/messaging/inbox/DelayRelay.java`
- Modify: `messaging-inbox/src/main/java/com/example/messaging/inbox/RetryQueue.java` (componente opcional `Relay relay`; o construtor de 2 argumentos continua, com `relay = null`), `InboxConsumer.java` (sobe e para um `DelayRelay` por `RetryQueue` com `relay != null`, no mesmo `start`/`stop`)
- Create: `messaging-inbox/docs/adr/0018-delay-relay.md`
- Test: `messaging-inbox/src/test/java/com/example/messaging/inbox/DelayRelayTest.java` (com `InMemoryMessaging` e `Clock` controlado)

**Interfaces:**
- Produces:
  - `public record RetryQueue.Relay(Supplier<MessageReceiver> source, MessageSender target)`: `source` lê a faixa; `target` é o destino principal.
  - `DelayRelay(String consumer, Duration delay, RetryQueue.Relay relay, Duration pollWait, int maxPerPoll, Clock clock)`, `void start()`, `void stop(Duration timeout)`. Thread platform `inbox-<consumer>-relay-<delay>`.
  - Laço: `receive`; para cada mensagem, `due = enqueuedAt + delay`. Se `now >= due`, encaminha já. Senão, segura com `keepAlive(message, delay + pollWait)` e encaminha no vencimento. Encaminhar = `target.send(cópia)` (corpo, atributos, `contentType`, `orderingKey`, `traceparent`, sem `deduplicationId`) + `ack`. Falha no `send` → `nack(message, Duration.ZERO)`.
  - `stop`: para de receber e faz `nack(…, ZERO)` nas seguradas.
  - Se o spike (6) mostrou que o limite de locks não aguenta o atraso, `maxPerPoll` do relay é 1 (segura só a cabeça da faixa) e o ADR-0018 registra o atraso máximo suportado.

- [ ] **Step 1:** testes: `messageIsForwardedAfterDelay`, `overdueMessageIsForwardedImmediately` (Review Focus 3), `forwardKeepsAttributesAndTraceparent`, `sendFailureReleasesMessage`, `stopReleasesHeldMessages`, `retryQueueWithoutRelayStartsNoThread`.
- [ ] **Step 2:** `mvn -pl messaging-inbox test -Dtest=DelayRelayTest`. Esperado: FAIL.
- [ ] **Step 3:** implementar e escrever o ADR-0018 (contexto: Kafka sem TTL; decisão; consequência: vazão da faixa = locks / delay, medida no spike).
- [ ] **Step 4:** `mvn -pl messaging-inbox test`. Esperado: PASS, sem regressão.
- [ ] **Step 5:** commit: `feat(inbox): DelayRelay para retry-queues em brokers sem TTL`.

### Task 8: Virtual threads na inbox

**Files:**
- Create: `messaging-inbox/src/main/java/com/example/messaging/inbox/ThreadKind.java` (`enum ThreadKind { PLATFORM, VIRTUAL; Thread.Builder builder(); }`)
- Modify: `ConsumerSettings.java` (novo último componente `ThreadKind threads`, `null` → `PLATFORM`; o construtor de 13 argumentos delega com `PLATFORM`), `InboxConsumer.java:129` (workers), `Worker.java:56` (lanes)
- Test: `messaging-inbox/src/test/java/com/example/messaging/inbox/InboxConsumerTest.java`

- [ ] **Step 1:** testes: `virtualThreadsRunWorkersAndLanes` (o handler registra `Thread.currentThread().isVirtual()` = true, com `keyLanes=2`), `defaultThreadsArePlatform`, `deadLetterPassStaysOnPlatform`.
- [ ] **Step 2:** rodar e ver falhar.
- [ ] **Step 3:** implementar, com os mesmos nomes de thread.
- [ ] **Step 4:** `mvn -pl messaging-inbox test`. Esperado: PASS.
- [ ] **Step 5:** commit: `feat(inbox): threads virtual ou platform por consumer`.

### Task 9: Starter

**Files:**
- Create: `messaging-spring-boot-starter/src/main/java/com/example/messaging/spring/kafka/KafkaProviderConnection.java`
- Modify: `MessagingProperties.java` (`Type.KAFKA`; `KafkaProvider(Type type, Map<String, String> consumer)`, com as properties do cliente para criar o `ShareConsumer` quando não houver bean; `Destination.deliveryCountLimit` (`Integer`); `topic` = tópico, `subscription` = share group, `lease` = lock duration), `ClientBeans.java`, `MessagingAutoConfiguration.java`, `TransportTags.java`, `messaging-spring-boot-starter/pom.xml` (`messaging-kafka` opcional)
- Modify: `messaging-spring-boot-starter/src/main/java/com/example/messaging/inbox/spring/InboxProperties.java` (`ConsumerOptions.threads`; `Queue.relay` (`Boolean`) e `Queue.source` (`String`, padrão `<consumer>.retry.<delay>`)), `ConsumerBuilder.java`, `InboxDestinations.java`
- Test: testes de auto-configuration seguindo os do Rabbit em `messaging-spring-boot-starter/src/test`

**Interfaces:**
- Consumes: Tasks 3–5, 7, 8.
- Produces:
  - Bean da aplicação: `Producer<byte[], byte[]>` (compartilhado) e, opcional, `Supplier<ShareConsumer<byte[], byte[]>>`. Sem o `Supplier`, o starter cria um consumer por receiver a partir de `messaging.providers.<n>.consumer`, forçando `share.acknowledgement.mode=explicit` e o `group.id` = `subscription`.
  - Validação no startup: receiver Kafka com `deliveryCountLimit < 3` → falha com mensagem que cita `delivery-count-limit` e o README. Estratégia `broker-delay` com Kafka → falha (já coberta pela regra existente da inbox; só conferir).
  - Métrica `messaging.receive.last.delivery` (counter, tags do `TransportTags`) quando `deliveryCount == deliveryCountLimit`.

- [ ] **Step 1:** testes: `kafkaProviderCreatesSenderAndReceiver`, `missingProducerBeanFailsStartup`, `consumerPropertiesForceExplicitAcknowledgement`, `deliveryCountLimitBelowThreeFailsStartup`, `relayQueueStartsRelayWithDefaultSource`, `threadsPropertyReachesConsumerSettings`.
- [ ] **Step 2:** rodar e ver falhar.
- [ ] **Step 3:** implementar.
- [ ] **Step 4:** `mvn -pl messaging-spring-boot-starter -am test`. Esperado: PASS.
- [ ] **Step 5:** commit: `feat(starter): provider kafka, relay de retry e threads por consumer`.

### Task 10: Loadtest

**Files:**
- Create: `messaging-loadtest/src/test/java/com/example/messaging/loadtest/KafkaFixture.java` (implementa `BrokerFixture` com `KafkaBroker` ou equivalente local); profiles `kafka.properties`, `kafka-virtual.properties`, `inmemory-virtual.properties`, `rabbit-virtual.properties`, `sqs-virtual.properties`, `jms-classic-virtual.properties` (cópias dos profiles padrão com `threads=virtual`)
- Modify: `messaging-loadtest/pom.xml` (`messaging-kafka`, `testcontainers-kafka`; `argLine` do failsafe com `-Djdk.tracePinnedThreads=short`), registro da fixture em `create`, leitura de `threads` no `LoadProfile`, `messaging-loadtest/README.md`

- [ ] **Step 1:** implementar e rodar `./messaging-loadtest/run-loadtest.sh` (ou `mvn -pl messaging-loadtest verify -Ploadtest -Dloadtest.profiles=kafka,kafka-virtual`). Esperado: os dois profiles drenam dentro do `timeoutSeconds`.
- [ ] **Step 2:** rodar os `*-virtual` dos outros brokers e anotar no README da inbox (Task 11) throughput comparado e se houve pinning (linhas `pinned` no log).
- [ ] **Step 3:** commit: `test(loadtest): fixture kafka e profiles com virtual threads`.

### Task 11: Documentação

**Files:**
- Create: `docs/adr/0012-kafka-share-groups.md` (altera o ADR-0001, como o ADR-0009 fez)
- Modify: `docs/adr/0001-escopo.md` (nota de alteração), `docs/adr/0007-capabilities-e-erros.md` (linha do Kafka), `docs/plan.md` (linha de decisão; tirar "sem Kafka"), `README.md` (módulo na tabela, coluna Kafka em "Diferenças por provedor", exemplo de uso, aviso de `kafka.version` com Spring Boot 4, alvo Confluent/Kafka 4.2+), `messaging-inbox/README.md` (linha do Kafka em "DLQ nativa x orçamento": limite padrão 5, arquiva em silêncio, `delivery-count-limit` 50 nos grupos de DLQ e `failed`; `threads`; `relay` em `retry.delayed.queues`; resultado do loadtest)

- [ ] **Step 1:** escrever. A tabela de diferenças usa os valores medidos no spike e nos contratos, não os do spec, onde divergirem.
- [ ] **Step 2:** `mvn verify` no projeto inteiro. Esperado: BUILD SUCCESS.
- [ ] **Step 3:** commit: `docs: kafka por share groups, delay relay e virtual threads`.
