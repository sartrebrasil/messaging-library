# ADR-0012: Kafka por share groups: adapter com lease controlado pela lib

- Status: aceito
- Data: 2026-12-02
- Altera: ADR-0001 (escopo)

## Contexto

O ADR-0001 deixou o Kafka fora porque ele é um log com offset, não uma fila com
lease, e o `messaging-inbox` não o cobria. O Kafka 4.2 tornou os **share
groups** (KIP-932) prontos para produção: o consumo é por mensagem, com ack
individual (`ACCEPT`, `RELEASE`, `REJECT`, `RENEW`), contagem de entregas
(`deliveryCount`) e lock com prazo (`share.record.lock.duration.ms`, padrão
30 s). É quase o modelo de lease da lib (ADR-0002, ADR-0005). O ambiente-alvo é
Confluent ou Apache Kafka 4.2+; o Amazon MSK fica fora (o 4.1 traz Queues só
como preview).

Os testes e o spike [F10](../spikes/f10-kafka-share-groups.md) mostraram onde o
modelo não casa sozinho:

- O `poll` lança `IllegalStateException` se algum record do poll anterior
  ficou sem ack, em modo explícito.
- O `RENEW` estende o lock, mas o record só volta a aceitar ack depois de um
  `poll` que o devolva.
- O broker **arquiva o record em silêncio** depois de
  `group.share.delivery.count.limit` entregas (padrão 5, no máximo 25), sem DLQ
  nenhuma.
- Não há atraso na devolução, TTL nem ordem: share groups não ordenam.

## Decisão

Um módulo novo, `messaging-kafka`, com `KafkaMessageSender` (sobre o
`Producer<byte[], byte[]>` da aplicação, ADR-0011) e `KafkaShareMessageReceiver`
(sobre um `ShareConsumer<byte[], byte[]>` que o receiver passa a possuir). O core
e o contrato não mudam. Sem Spring Kafka (ADR-0001): o SDK oficial,
`kafka-clients` 4.2 ou superior.

### Mapeamento do contrato

| Contrato | Kafka (share groups) |
|---|---|
| Destino do sender | Tópico |
| Destino do receiver | Tópico mais share group (o papel da subscription, ADR-0003) |
| `messageId` | `tópico-partição-offset` (o Kafka não tem id), ou o `deduplicationId` da cópia, gravado como header reservado: as cópias da inbox (retry, relay) mantêm o id original |
| `orderingKey` | Key do record. Só afeta a partição; não dá ordem no consumo (`orderedDelivery = false`) |
| Atributos, `contentType`, `traceparent` | Headers do record |
| `deliveryCount` | `ConsumerRecord.deliveryCount()` |
| `leaseExpiresAt` | Quando o lock foi tomado ou renovado, mais a duração do lock do grupo |
| `ack`, `nack(0)` | `ACCEPT`, `RELEASE`, cada um confirmado na hora (`commitSync`) |
| `ackAll` | Um `commitSync` para o lote; `batchesAck() = true` |
| `extendLease`, `keepAlive` | `RENEW`, com o `poll` que devolve o record (abaixo) |
| `nack` com atraso | `IllegalArgumentException`: `delayedRedelivery = false`, `maxRedeliveryDelay = 0` |
| `deadLetter` | Cópia para o sender de DLQ e depois `ACCEPT`; `nativeDeadLetter = false` |
| Ack de lock vencido | O `commitSync` devolve `InvalidRecordStateException` por partição, que vira `LeaseExpiredException` (`reportsLeaseExpiredOnAck = true`) |
| `publisherDeduplication` | `false`: o producer idempotente só cobre o retry do próprio producer |

### Um consumer por receiver, com buffer

`ShareConsumer` não é thread-safe e o receiver precisa ser (lanes e `keepAlive`
chamam de outras threads). Um lock protege todo acesso, e cada receiver tem o
seu consumer. Por causa das duas regras do cliente acima, o receiver guarda os
records em mãos:

- Antes de cada `poll`, o que ainda está em mãos e dentro do prazo é renovado
  (`RENEW`), e o que passou do prazo é devolvido (`RELEASE`). O `poll` nunca
  lança por pendentes, mesmo que o chamador faça `receive` com mensagens ainda
  sem ack.
- `extendLease` e `ack` fazem o `poll` que devolve os records renovados. Esse
  `poll` pode trazer records novos: ficam num buffer e saem no próximo
  `receive`, renovados junto com os demais. Assim o `keepAlive` funciona com o
  worker preso no handler, sem nenhum `receive` no meio.
- Um `RENEW` que o broker recusa (o lock venceu antes de chegar) volta como erro
  da partição no `commit`, e o record é descartado do receiver; um renovado que
  o `poll` não devolve até o fim do lock também é esquecido. O `poll` que
  devolve os renovados traz no máximo `max.poll.records` por vez e, perto desse
  teto, a renovação não fecha (F10: 200 em mãos com `max.poll.records=500` por
  60 s sem perda; 100 com 100 perderam tudo). Por isso o receiver só segura
  `maxHeld` records ao mesmo tempo (padrão 200; `max.poll.records` 500 no
  `consumerConfig`) e, no teto, espera acks em vez de fazer `poll`. Um
  `extendLease` logo depois de uma rodada de renovação não renova de novo.
- O modo de ack é `explicit`, sempre. `KafkaShareMessageReceiver.consumerConfig`
  recusa `implicit` e força `explicit`.
- `ack` confirma pelo `ConsumerRecord`; a sobrecarga por offset não funciona
  para os records do receiver (F10).

### Limite de entregas

O broker arquiva o record depois de `group.share.delivery.count.limit` entregas.
Para a mensagem não sumir sem passar pela `failed`:

- O receiver recebe o limite do grupo (`deliveryCountLimit`, padrão 5). Um
  `nack` numa mensagem com `deliveryCount >= limite` vira
  `deadLetter(mensagem, "delivery-count-limit")` no próprio receiver, quando ele
  tem sender de DLQ. Isso cobre o caminho principal, o `nack(0)` do passe de
  nível 3, o do redrive e o do `DelayRelay`, sem mudar a inbox.
- O mesmo vale para os outros caminhos em que o receiver devolve um record: lease
  vencido antes do próximo `poll` e `close()`. Na última entrega o receiver copia
  para a DLQ (melhor esforço: o record pode já ter vencido no broker).
- Sem sender de DLQ (o receiver que lê a própria DLQ ou a `failed`), o `nack`
  faz `RELEASE` e registra um log ERROR. Esses grupos precisam de limite alto: o
  máximo do broker é 25 (`group.share.max.delivery.count.limit`).
- Com o `Admin` (`withAdmin(admin, group)`), o receiver lê o `share.delivery.count.limit` e o lock reais do
  share group no primeiro `receive` e no `checkAccess`, e usa o do grupo quando o
  limite declarado é maior (com aviso): um limite acima do real desligaria a guarda.
- A inbox gasta uma entrega por mensagem (1 com `hold` ou `retry-queues`), mais
  o lease vencido e o shutdown. O starter falha no startup com
  `delivery-count-limit` abaixo de 3 ou acima de 25 (acima do máximo do broker, a
  guarda do receiver nunca dispararia).
- Garantia: melhor esforço com folga, como o `delivery-limit` do RabbitMQ. Um
  lease vencido ou shutdown exatamente na última entrega ainda arquiva. O
  receiver avisa quando entrega uma mensagem na última entrega, e o starter
  conta em `messaging.receive.last.delivery`.

### Retry persistente

O Kafka não tem TTL nem devolução entre tópicos, então `retry-queues` precisa do
`DelayRelay` da inbox ([ADR-0018](../../messaging-inbox/docs/adr/0018-delay-relay.md)).
A estratégia `broker-delay` não existe aqui.

### Erros, completando o ADR-0007

| Exceção da lib | Kafka |
|---|---|
| `DestinationNotFoundException` | `UnknownTopicOrPartitionException`; ou `TimeoutException` "not present in metadata" (producer com auto-create desligado) |
| `AccessDeniedException` | `TopicAuthorizationException`, `GroupAuthorizationException` |
| `MessageTooLargeException` | `RecordTooLargeException`; o sender valida corpo, key e headers antes |
| `ThrottledException` | `ThrottlingQuotaExceededException` |
| `LeaseExpiredException` | `InvalidRecordStateException` no commit; consumer fechado; lease vencido localmente |
| `MessagingException` retryable | `RetriableException` |

O `checkAccess` do sender é `partitionsFor`. O share consumer não tem API de
metadados: o do receiver usa o `Admin` da aplicação (`withAdmin`), e sem ele só
confere que o receiver está aberto.

## Consequências

- Trocar para o Kafka muda dependência e configuração, não código. O que não
  iguala está nas capabilities: sem ordem, sem atraso no `nack`, sem
  deduplicação no envio.
- Cada mensagem em mãos custa um `RENEW` por `poll` e por `keepAlive`. A vazão
  de uma faixa do `DelayRelay` fica em locks por partição ÷ atraso; o spike não
  conseguiu medir o limite (F10).
- A versão do `kafka-clients` que o Spring Boot 4 gerencia pode ser anterior à
  4.2: a aplicação precisa sobrescrever `kafka.version`.
- Consumer group clássico (offset cumulativo) fica como alternativa futura, se
  precisarmos de ordem por partição ou de broker anterior à 4.2.
