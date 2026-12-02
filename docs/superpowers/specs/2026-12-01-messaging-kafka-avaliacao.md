# messaging-kafka: avaliação de viabilidade

- Status: avaliação, não é design aprovado. Ponto de partida para o brainstorming do módulo.
- Data: 2026-12-01
- Base: leitura do core (`MessageReceiver`, `MessageSender`, `Capabilities`, `ReceivedMessage`), ADRs 0001, 0002, 0003, 0005, 0006 e 0009, `RabbitMessageReceiver` e `MessagingContract`.
- Não verificado: build e testes não foram rodados, a versão do `kafka-clients` não foi escolhida, e a semântica do Kafka vem de conhecimento do cliente, não de teste. O comportamento da inbox sem `deliveryCount` não foi conferido (ponto 6).

## Veredito

Viável, mas muda o escopo da lib.

- O ADR-0001 exclui Kafka: "são logs com offset, não filas com lease (ADR-0002). O `messaging-inbox` também não cobre Kafka". `docs/plan.md:17` repete.
- Precedente: o ADR-0009 alterou o ADR-0001 para RabbitMQ e ActiveMQ, com lease controlado pela lib. Caminho: ADR-0012 alterando o ADR-0001.
- O critério de emulador do ADR-0001 é atendido: Testcontainers sobe Kafka em modo KRaft.

## O que encaixa

| Tema | Encaixe |
|---|---|
| Sender | Fácil. `KafkaProducer` é thread-safe, `send().get()` é síncrono. Tamanho próximo de `RabbitMessageSender` (220 linhas). |
| Topologia | Sender = tópico. Receiver = tópico + consumer group (papel da subscription do Azure, ADR-0003). |
| Atributos e traceparent | Headers do record. `orderingKey` = key do record. |
| `messageId` | O Kafka não tem. Sintetizado como `topic-partition-offset`. |
| Deduplicação | Sem equivalente (producer idempotente só cobre retry do próprio producer). `publisherDeduplication = false`. |
| `deadLetter` | Cópia para tópico DLQ via `MessageSender`, depois ack. Igual ao Rabbit. |
| `ackAll` | Um `commitSync` por lote. `batchesAck() = true`, alinhado com o `ackAll` recente da inbox. |

## Pontos difíceis (todos no receiver)

1. **`ack` por mensagem.** O commit é um offset cumulativo por partição. Rastrear acks por partição e commitar só o prefixo contíguo. Acks fora de ordem (key-lanes da inbox) deixam lacunas e geram duplicatas após queda; a inbox é idempotente.
2. **`nack` e lease vencido.** Sem devolução individual: `seek` de volta ao offset, pulando o que já foi confirmado. Atraso do `nack` = `pause` da partição (bloqueia a partição inteira, como o grupo no SQS FIFO).
3. **Thread-safety.** `KafkaConsumer` não é thread-safe, o receiver precisa ser (`keepAlive` e lanes chamam de outras threads). Lock como no Rabbit. `ack` só registra; o commit sai no `receive` ou no `ackAll`.
4. **Rebalance = lease perdido.** `ConsumerRebalanceListener` muda uma época; acks pendentes lançam `LeaseExpiredException` (igual à época do channel no Rabbit).
5. **`keepAlive` longo.** O consumer sai do grupo se passar `max.poll.interval.ms` sem `poll`. Começar exigindo `max.poll.interval.ms` maior que o maior `maxTotal` (como o `consumer_timeout` do Rabbit). Alternativa: `pause` + `poll(0)` no keepAlive.
6. **`deliveryCount`.** O Kafka não conta; devolver vazio. O `Worker` da inbox já avisa quando falta a contagem, mas **não foi conferido** como retry e poison pill se comportam sem ela. Verificar antes de prometer a inbox sobre Kafka.
7. **Ordem (decisão em aberto).** A partição já é ordenada, mas o teste `orderedKeyWaitsForThePreviousMessageToBeSettled` exige que a2 não seja entregue antes do ack de a1, e um poll entrega as duas juntas. Opções: (a) uma mensagem em voo por partição (vazão limitada ao número de partições); (b) `orderedDelivery=false` e pular esse teste.

## O que fazer

- **Módulo** `messaging-kafka`: `KafkaMessageSender`, `KafkaMessageReceiver`, `KafkaCodec`, `KafkaErrors`.
- **Build:** módulo no `pom.xml` pai, propriedade da versão do `kafka-clients`, entrada no `messaging-bom`.
- **Testes:** contrato do testkit e contrato da inbox (Testcontainers); unitários de watermark, seek e rebalance com `MockConsumer`.
- **Docs:** ADR-0012; editar ADR-0001, `plan.md`, README e capabilities do ADR-0007.
- **Starter:** `KafkaProviderConnection`, properties, auto-configuration, tags de métricas. Pelo ADR-0011, a app fornece o producer (compartilhável) e, para o consumer (stateful, um por receiver), um `Supplier` ou as properties, não uma instância.
- **Fora do escopo:** criar tópicos (Terraform), Kafka Streams, transações exactly-once, schema registry, lag e admin, replay por offset ou timestamp.

## Abordagens

- **A. Sender e receiver com semântica de fila.** A inbox funciona sem mudar; o receiver é o trabalho pesado. Pode entregar sender primeiro, receiver depois.
- **B. Só sender.** Publicar em Kafka pelo `MessageSender` (ex.: saída da outbox). Quase sem risco; adia os pontos 1 a 7.
- **C. Fora desta lib.** Quem quer Kafka usa o cliente nativo; o valor do Kafka é replay e offset, que esta abstração esconde.

Recomendação: A em duas etapas (sender, depois receiver). Se a necessidade for só publicar, B basta.

## Em aberto

- Para que o Kafka: só publicar, consumir com a inbox (retry, idempotência, DLQ) ou trocar de provedor sem mudar código? Decide A ou B.
- Ponto 7: ordem por partição com uma mensagem em voo, ou `orderedDelivery=false`.
- Ponto 6: conferir a inbox sem `deliveryCount`.
- Versão do `kafka-clients`.
- Prazo não estimado.
