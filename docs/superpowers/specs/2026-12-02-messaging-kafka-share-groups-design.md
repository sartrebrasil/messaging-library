# messaging-kafka (share groups) e virtual threads na inbox — design

- Status: rascunho para aprovação. Não implementar antes do aprovo.
- Data: 2026-12-02
- Base: avaliação de 2026-12-01 (`2026-12-01-messaging-kafka-avaliacao.md`), ADRs 0001, 0002, 0005, 0009, 0011, `RabbitMessageReceiver`, `OutcomeApplier`, `Worker`, `InboxConsumer` e `messaging-inbox/README.md`.
- Executor previsto: Sonnet, a partir do plano que sai deste design.

## Intenção

Consumir Kafka com a inbox completa (retry em três níveis, DLQ com motivo e metadados, `failed`, idempotência, redrive), pelo mesmo `MessageReceiver` dos outros brokers. Trocar de broker continua sendo só dependência e configuração. Junto, permitir virtual threads nos workers da inbox (Java 21).

## Objetivos

1. Módulo `messaging-kafka` com `KafkaMessageSender` (producer) e `KafkaShareMessageReceiver` (share group, KIP-932), passando no `MessagingContract` e no `InboxContract` com Testcontainers.
2. Retry persistente com backoff exponencial em brokers sem atraso nativo e sem TTL (Kafka): relay de tópicos de espera (seção "Retry persistente no Kafka").
3. Starter: Kafka por properties (`messaging.*`), métricas, `traceparent` e health, como os demais provedores.
4. Virtual threads configuráveis nos workers e lanes da inbox.

## Não objetivos

- Consumer group clássico (offset cumulativo). Fica como alternativa futura se precisarmos de ordem por partição ou de broker < 4.2.
- Ordem por `orderingKey` no consumo: share groups não garantem ordem. `orderedDelivery = false`.
- Deduplicação no envio (`publisherDeduplication = false`): o producer idempotente só cobre o retry do próprio producer.
- Criar tópicos, configurar o share group no broker, Kafka Streams, transações, schema registry, lag/admin, replay por offset.
- Azure e GCP com virtual threads medidos: entram só como configuração, sem medição nesta entrega.

## Antiobjetivos

- Mensagem perdida em silêncio. O broker arquiva o record quando passa de `group.share.delivery.count.limit` (padrão 5) sem DLQ nenhuma. Se o orçamento da inbox passar desse limite, a mensagem some sem passar pela `failed`. O design tem de impedir isso (ver "Limite de entregas").
- Virtual threads ligados por padrão sem medição: no Java 21, `synchronized` prende o virtual thread na carrier (pinning; só resolvido no Java 24, JEP 491). Clientes JMS e AMQP usam muito `synchronized`.

## Restrições

- Java 21, Spring Boot 4, sem Spring Kafka (ADR-0001: SDK oficial do provedor). Cliente: `org.apache.kafka:kafka-clients` 4.2.x.
- Broker Apache Kafka **4.2 ou superior**: share groups ficam prontos para produção no 4.2 (o tipo de ack `RENEW` entra aí). No 4.0/4.1 são early access/preview.
- **Ambiente-alvo (decisão do usuário, 2026-12-02): Confluent ou Apache Kafka 4.2+.** Amazon MSK fica fora do escopo (o MSK 4.1 traz Queues só como preview). Confluent Cloud: GA.
- O adapter não depende de Spring (igual aos outros). O core continua só JDK.
- A versão do `kafka-clients` que o Spring Boot 4 gerencia pode ser anterior à 4.2: a aplicação precisa sobrescrever `kafka.version`. Documentar no README.

## Abordagens consideradas

| | |
|---|---|
| A. Consumer group clássico, offset controlado pela lib | Funciona em qualquer Kafka e mantém ordem por partição. É o receiver mais complexo da lib (marca d'água por partição, `seek` no `nack`, rebalance como lease perdido). Descartada por ora. |
| B. Uma mensagem em voo por partição | A simplificada, ordem estrita, vazão limitada ao número de partições. Descartada. |
| **C. Share groups (escolhida)** | Ack por mensagem (`ACCEPT`/`RELEASE`/`REJECT`/`RENEW`), `deliveryCount` e lock com prazo: quase o modelo de lease da lib (ADR-0002/0005). Receiver do tamanho do Rabbit. Custo: broker 4.2+, sem ordem. |

## Desenho

### Mapeamento do contrato

| Contrato | Share groups |
|---|---|
| Destino do sender | Tópico |
| Destino do receiver | Tópico + share group (papel da subscription, ADR-0003) |
| `messageId` | `topic-partition-offset` (o Kafka não tem id) |
| `orderingKey` (envio) | Key do record. Só afeta a partição; não dá ordem no consumo |
| Atributos, `contentType`, `traceparent` | Headers do record, pelo `AttributeCodec`/`ReservedAttributes` do `spi` |
| `enqueuedAt` | Timestamp do record (`CreateTime` ou `LogAppendTime`, o que o tópico usar) |
| `deliveryCount` | `ConsumerRecord.deliveryCount()` |
| `leaseExpiresAt` | `receivedAt` + lock duration do grupo (`group.share.record.lock.duration.ms`, padrão 30 s), informada ao receiver na construção porque o cliente não expõe |
| `ack` | `acknowledge(record, ACCEPT)` |
| `ackAll` | Acknowledge de todos + um `commitSync` (`batchesAck() = true`) |
| `nack(delay)` | `RELEASE` (imediato). `delayedRedelivery = false`; `delay > 0` lança `IllegalArgumentException` como no Rabbit |
| `extendLease` / `keepAlive` | `RENEW` (Kafka 4.2) |
| `deadLetter(reason)` | Cópia para o tópico de DLQ pelo `MessageSender` + `ACCEPT`. `nativeDeadLetter = false` (o `REJECT` só arquiva, sem destino) |
| `checkAccess` | Metadados do tópico e describe do grupo, sem consumir |

### Modelo de threads

`KafkaShareConsumer` não é thread-safe, e o receiver precisa ser (lanes e `keepAlive` chamam de outras threads). Segue o padrão do `RabbitMessageReceiver`: um lock por receiver; `ack`/`nack`/`renew` só enfileiram a confirmação; o envio sai no próximo `receive` (piggyback no `poll`) ou no `commitSync` do `ackAll`. Um receiver = um `KafkaShareConsumer`. A inbox já cria um receiver por worker (`Supplier<MessageReceiver>`).

Modo de ack: `share.acknowledgement.mode=explicit`, sempre. O receiver recusa a configuração implícita na construção.

### Lease vencido

Ack de um record cujo lock venceu volta como erro por partição no resultado do commit (`InvalidRecordStateException` esperado). O receiver traduz para `LeaseExpiredException` e declara `reportsLeaseExpiredOnAck = true`. **Verificar no spike** (ver "Para o executor").

### Limite de entregas

O broker arquiva o record depois de `group.share.delivery.count.limit` entregas (padrão 5). Regras:

- `nack` com `delay = 0` (nível 1 esgotado devolve ao broker) gasta uma entrega.
- A estratégia de nível 2 no Kafka nunca é `broker-delay` (não há atraso). Com `hold` ou `retry-queues`, a inbox usa 1 entrega por mensagem, mais as de lease vencido e shutdown.
- O receiver recebe o limite configurado no grupo (property `delivery-count-limit`, padrão 5). `Capabilities` **não muda** (decisão do design: evita mexer em todos os adapters).
- **Proteção fica no adapter, não na inbox:** um `nack` numa mensagem com `deliveryCount >= limite` vira `deadLetter(message, "delivery-count-limit")` no próprio receiver, quando ele tem sender de DLQ. Isso cobre de uma vez o caminho principal, o `nack(0)` do `PassReader` (nível 3), o do `DefaultInboxRedrive` e o do `DelayRelay`, sem mudar `Worker`/`OutcomeApplier`. Sem sender de DLQ (o receiver que lê a própria DLQ ou a `failed`), o `RELEASE` segue, com log ERROR e métrica.
- Topologia exigida (README): share groups da DLQ e da `failed` com `delivery-count-limit` alto (ex.: 50), porque os passes de nível 3 e o redrive devolvem com `nack(0)`.
- No startup, o starter falha se o orçamento da inbox (entregas previstas) passar de `limite − 2` (folga para lease vencido e shutdown).
- Garantia: **melhor esforço com folga, documentado**, igual ao `delivery-limit` do RabbitMQ (que também descarta). Lease vencido ou shutdown exatamente na última entrega ainda arquiva; o receiver registra métrica quando entrega uma mensagem com `deliveryCount == limite`, para alerta.

### Retry persistente no Kafka

Hoje `retry-queues` copia para uma fila de espera com TTL e o broker devolve para a principal quando o TTL vence. **O Kafka não tem TTL nem devolução**, então `retry-queues` não funciona sozinho. Proposta:

- **`DelayRelay`** (novo, no `messaging-inbox`, genérico sobre `MessageReceiver` + `MessageSender`): consome uma faixa de espera (`pedidos.retry.30s`), espera até `enqueuedAt + delay` da faixa segurando o lease com `keepAlive`, envia a cópia para o tópico principal e confirma. Como cada faixa tem atraso fixo, as mensagens chegam quase em ordem de vencimento. Não toca no handler do usuário.
- Ligado por configuração explícita: cada faixa de `retry.delayed.queues` ganha `relay: true` e um `source` (o receiver da faixa: tópico + share group, nomeado pela aplicação, padrão `<consumer>.retry.<delay>`). Sem `relay`, nada muda (Rabbit segue com TTL). Sem nova capability.
- Roda em toda instância, junto do `InboxConsumer` que o configurou, com o mesmo ciclo de vida (start/stop). Um worker por faixa.
- Shutdown: para de receber e devolve as seguradas com `nack(0)`. Gasta uma entrega; a proteção do adapter acima cobre a última.
- Para atrasos maiores que o lock, o relay depende do `RENEW` (`keepAlive`). Segurar locks por muito tempo esbarra no limite de records em voo por partição (`group.share.partition.max.record.locks`): a vazão de uma faixa fica em `locks / delay`. O spike mede isso. Se não aguentar 15 min (o `retry.delayed.max` padrão), o relay passa a segurar só a cabeça da faixa e o README limita o atraso das faixas.
- Alternativa descartada: só `hold` no Kafka. Não é persistente: uma queda perde a espera e gasta uma entrega.

Isso amplia o módulo inbox. Precisa de ADR próprio em `messaging-inbox/docs/adr` (próximo livre: 0018).

### Sender

`KafkaMessageSender` sobre um `Producer<byte[], byte[]>` da aplicação (ADR-0011: compartilhável, não fecha). `send` = `send().get()` com timeout; `sendAll` = envia todos e espera cada future, devolvendo as falhas por posição. `maxMessageBytes` configurado (alinhado a `max.request.size` / `message.max.bytes`). `checkAccess` = `partitionsFor(topic)`. Erros mapeados em `KafkaErrors` (tópico inexistente, autorização, `RecordTooLargeException`, throttling).

### Starter

`KafkaProviderConnection`, properties (`messaging.kafka.*` e por destino: `topic`, `share-group`, `lock-duration`, `delivery-count-limit`), auto-configuration condicional ao `messaging-kafka` no classpath, tags de métricas (`TransportTags`). Pelo ADR-0011, a aplicação fornece o `Producer` (bean) e, para o consumer (stateful, um por receiver), um `Supplier<ShareConsumer<byte[], byte[]>>` ou as properties do cliente. Nunca uma instância única.

### Virtual threads

- `ConsumerSettings` ganha `threads: platform | virtual` (padrão `platform`). `InboxConsumer` e `Worker` usam `Thread.ofVirtual()` ou `Thread.ofPlatform()` conforme o setting, com os mesmos nomes de thread. O `passScheduler` (nível 3) fica em platform.
- Property no starter: `messaging.receivers.<nome>.threads`.
- `messaging-loadtest`: nova `BrokerFixture` de Kafka; profile `*-virtual` por broker coberto (inmemory, rabbit, sqs, jms-classic, kafka), comparando com o platform. O relay e o `passScheduler` ficam em platform e fora da medição. Roda com `-Djdk.tracePinnedThreads=short` e registra o pinning no relatório. A recomendação por broker vai para o README da inbox.

### Testes

- `KafkaMessagingContractTest` e `KafkaInboxContractTest` com Testcontainers (`apache/kafka` 4.2.x, KRaft, share groups habilitados). Pulam sem Docker, como os outros.
- O teste de ordem do contrato é pulado por capability (`orderedDelivery = false`), como já acontece em brokers sem ordem.
- Unitários: tradução de erros, codec de headers, lock do receiver (ack de outra thread), regra da última entrega, `DelayRelay` com o `InMemoryMessaging` do testkit e relógio controlado.
- Starter: teste de auto-configuration e da validação do limite de entregas.

### Documentação

ADR-0012 em `docs/adr` (Kafka por share groups, altera o ADR-0001 como o ADR-0009 fez), ADR-0018 em `messaging-inbox/docs/adr` (`DelayRelay`), `plan.md`, README (módulo, tabela de diferenças por provedor, exemplo de uso), README da inbox (linha do Kafka na tabela "DLQ nativa x orçamento", `threads`), capabilities no ADR-0007, `messaging-bom` e pom pai.

## Para o executor (decisões deixadas a quem constrói)

- **Spike antes do receiver (curto, descartável):** confirmar com o container 4.2: (1) como volta o erro de ack com lock vencido; (2) se `RENEW` funciona em modo explícito e com que frequência; (3) se `deliveryCount` começa em 1; (4) como habilitar share groups no container (feature `share.version` / config de broker); (5) o que o `poll` faz em modo explícito com records do poll anterior ainda sem ack (se lançar erro, o `receive` não faz `RELEASE` implícito: lança `IllegalStateException` clara, e os testes do `MessagingContract` que deixam mensagem pendente entre receives são pulados por capability ou ganham variante; registrar quais); (6) limite de locks por partição com `RENEW` por 15 min. Ajustar o mapeamento acima ao que o spike mostrar e registrar em `docs/spikes/f10-kafka-share-groups.md`.
- Nomes exatos de classes e properties, desde que sigam o padrão dos outros adapters.
- Timeout do `send().get()` e tamanho padrão do `maxMessageBytes`.
- Ordem de entrega: sender e contrato do sender primeiro; spike; receiver; inbox contract; `DelayRelay`; starter; virtual threads; docs.
