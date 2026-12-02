# Spike F10: Kafka por share groups (KIP-932)

- Data: 2026-12-02
- Broker: `apache/kafka:4.3.1` (KRaft, nó único); cliente `org.apache.kafka:kafka-clients` 4.3.1
- Origem: [spec](../superpowers/specs/2026-12-02-messaging-kafka-share-groups-design.md), Task 1 do plano
- Código: `ShareGroupSpikeTest` (desabilitado; reative para reproduzir)

| Pergunta | Resultado | Como |
|---|---|---|
| Habilitar share groups no container | `share.version=1` pelo `Admin.updateFeatures` (o `kafka-features.sh` dentro do container não alcança o listener anunciado). O broker precisa de um listener interno (`PLAINTEXT://localhost:9092`) além do listener do host: o `Persister` do share coordinator conecta no listener anunciado. `group.share.min.record.lock.duration.ms` padrão é 15000; para lock de 2 s nos testes, baixar o mínimo (`KAFKA_GROUP_SHARE_MIN_RECORD_LOCK_DURATION_MS=1000`). A config de grupo é `share.record.lock.duration.ms` (sem `group.` no prefixo) e `share.auto.offset.reset=earliest` | `KafkaBroker` |
| (3) `deliveryCount` começa em 1? | Sim. Vale 2 depois de um `RELEASE`. `ConsumerRecord.deliveryCount()` é `Optional<Short>` | `firstDeliveryCountIsOne` |
| Lock duration | `ShareConsumer.acquisitionLockTimeoutMs()` expõe a duração do lock do grupo (`Optional<Integer>`, 2000 no teste). O receiver pode usá-la em vez de depender só da property | idem |
| (1) Ack depois do lock vencido | **Não passa em silêncio.** `acknowledge()` não lança; o `commitSync()` devolve `Map<TopicIdPartition, Optional<KafkaException>>` com `InvalidRecordStateException` ("The acknowledgement of delivery could not be completed") para a partição | `ackAfterLockExpiredReturnsError` |
| (2) `RENEW` em modo explícito | **Estende o lock** (5 renovações em 6 s com lock de 2 s: nenhuma reentrega para outro consumer; `commitSync` sem erro). **Mas** depois do `commitSync` do `RENEW` o record fica não-confirmável: `acknowledge(record, X)` lança `IllegalStateException("The record cannot be acknowledged.")` até que um `poll()` devolva o record de novo (mesmo offset, mesmo `deliveryCount`). Só então ele pode receber `ACCEPT`/`RELEASE`/novo `RENEW` | `renewExtendsLock`, `acceptRightAfterRenewWithoutPoll` |
| (5) `poll` com records sem ack, modo explícito | **Lança `IllegalStateException("All records must be acknowledged in explicit acknowledgement mode.")`**, também quando só parte dos records do poll anterior tem ack. Um `RENEW` conta como ack para o `poll` (o `poll` seguinte devolve os renovados) | `pollWithUnackedRecordsInExplicitMode`, `acceptRightAfterRenewWithoutPoll` |
| (6) Locks por partição com `RENEW` | **Resolvido depois, ver "Medições adicionais".** Primeira tentativa: Como o `RENEW` devolve o record no `poll`, a contagem do teste (22988 "adquiridos" de 2500 produzidos) é de reentregas dos renovados, não de locks distintos. Não foi medido o limite `group.share.partition.max.record.locks` | `renewHoldsManyLocks` |

## Impacto no design

- Ack de lock vencido e `deliveryCount` batem com o spec: `LeaseExpiredException` a partir do `InvalidRecordStateException` do `commitSync`, `reportsLeaseExpiredOnAck = true`.
- **`RENEW` atravessa o `poll`.** O `keepAlive` do `Worker` roda enquanto a thread do worker está dentro do `handleAll` (nenhum `receive` acontece até o `ackAll`). Um `RENEW` mid-processamento deixa o record não-confirmável até o próximo `poll`, e o `ackAll` do fim do lote falharia com `IllegalStateException`.
- **`poll` exige todos os records do poll anterior confirmados.** Um receiver thread-safe precisaria, em `extendLease`, fazer sob o lock: `RENEW` de todos os pendentes + `commitSync` + `poll(0)` para re-expor os renovados, guardando em buffer interno os records novos que o `poll` trouxer (e filtrando os renovados do próximo `receive`). É viável, mas muda o desenho (buffer interno, estado por record, `receive` que não é só `poll`) e não é o "piggyback" do spec.
- Registrado como gate da Task 1, Step 4 (condições 2 e 5). **Decisão do usuário (2026-12-02): receiver com buffer.** Implementado como `KafkaShareMessageReceiver`; validado contra o broker real nos contratos da Task 6.

## Achados da implementação (Tasks 4 a 6)

| Achado | Consequência |
|---|---|
| `acknowledge(topic, partition, offset, type)` não funciona para records em mãos do receiver (o ack volta como `IllegalStateException`); `acknowledge(record, type)` funciona | O receiver guarda o `ConsumerRecord` e confirma por ele |
| `group.share.max.delivery.count.limit` do broker aceita no máximo **25**; o `share.delivery.count.limit` do grupo (config de grupo, via `Admin`) precisa ser menor ou igual | O "50" do spec não é possível: DLQ e `failed` usam 25, o máximo |
| Com `auto.create.topics.enable=false`, o producer espera o `max.block.ms` e falha com `TimeoutException: Topic X not present in metadata` | `KafkaErrors` traduz essa mensagem para `DestinationNotFoundException` |
| O share consumer assina tópico inexistente sem erro | `checkAccess` do receiver usa o `Admin` da aplicação (`withAdmin`); sem ele só confere que está aberto |
| Entrada no grupo leva alguns segundos no primeiro `poll` | O contrato usa `settle` de 30 s |

Contratos no Kafka real: core 30 testes (5 pulados: 4 de ordem e atraso por capability, mais `nackAboveMaximumDelayIsRejected`), inbox 15 (2 pulados: `brokerDelayThenDeadLetter` por capability e `nativeDeliveryLimitIsWhatTheBrokerDoes`, porque o adapter troca o arquivamento do broker por dead letter).

## Medições adicionais (2026-12-02, `ShareGroupBehaviorTest`, desabilitado; lock de 2 s)

| Medição | Resultado | Consequência |
|---|---|---|
| 200 records em mãos de um receiver, um `keepAlive` por record, por 60 s (30 locks), `max.poll.records=500` | Nenhum perdido; outro consumer não recebeu nada; `ackAll` sem falha | Este é o padrão do receiver (`maxHeld` 200) |
| 200 em mãos com `max.poll.records=100` | 100 perdidos; o outro consumer recebeu 1408 reentregas | O `poll` que devolve os renovados traz no máximo `max.poll.records`; sem folga a renovação não fecha |
| 100 em mãos com `max.poll.records=100` | Os 100 perdidos | Nem encher o teto funciona: o receiver para de pegar records em `maxHeld` (padrão 40% do `max.poll.records`) |
| Um `extendLease` por record, cada um renovando todos | Mesma perda; o custo era quadrático mas não era a causa | O receiver agrupa: um `extendLease` dentro de 1/6 do lock da última renovação não renova de novo |
| Limite `group.share.partition.max.record.locks` (2000) | **Não alcançado:** com `max.poll.records` 100, um receiver pega no máximo ~100 de uma partição | O teto prático por receiver é o `maxHeld`, bem abaixo do limite do broker |
| 3 consumers ativos, 3 partições, 300 records | **Um consumer pega todos** (A, ou C, conforme a execução) em ~12 s; os outros 0 | Não há distribuição por receiver em rajada curta; o paralelismo é por receivers que fazem `poll` ao mesmo tempo sob carga |
| Um consumer "preso" (entrou, pegou 30, nunca mais faz `poll`, não sai do grupo) + 2 ativos + 300 novos | **Não determinístico:** numa execução o ativo levou os 300 em 6 s; em outra **ninguém levou nada em 90 s** | Um consumer parado mas dentro do grupo pode privar o grupo (o cliente faz prefetch em segundo plano). `shutdown` e `close()` do worker importam; o health check deve olhar `lastReceive` |

### Fechando o que ficou em aberto (mesmo dia)

| Medição | Resultado |
|---|---|
| 200 em mãos, lock padrão de 30 s, 15 min corridos (`keepAlive` por record) | **Nenhum perdido, nenhum roubado, `ackAll` sem falha** (908 s) |
| `DelayRelay` contra o Kafka real, atraso de 75 s (2,5 locks), 50 mensagens | 50 de 50, sem duplicata; a primeira a 75,03 s e a última a 76,5 s |
| Consumer preso com `max.poll.interval.ms=10000` (3 rodadas) | O ativo passou a receber em 10,3 s, 10,3 s e 5,2 s: **o consumer parado sai do grupo ao passar o `max.poll.interval.ms`** e os outros assumem. O padrão do cliente é 5 min, então a privação de um consumer preso dura até lá |
| 200 em mãos com 3000 records esperando no tópico, 60 s | Nenhum perdido; o receiver nunca passou de 200 em mãos: o backlog não entra no buffer enquanto os 200 estão renovados |
| Carga com 4 receivers no mesmo grupo (loadtest, 10 000 mensagens) | Drenou, sem duplicata (`dup=0`), 255 msg/s |

Recomendação: a privação por consumer preso é limitada pelo `max.poll.interval.ms`; se 5 min for muito, defina um valor menor em `messaging.providers.<n>.consumer` (precisa ficar acima do intervalo entre `poll`s do worker, que o `keepAlive` e o `receive` mantêm abaixo do lock).

Limitações: uma execução por configuração (o consumer preso, três); broker de nó único, sem rede entre cliente e broker.

## Menores adiados (revisão final, sem correção)

- A faixa do relay herda as options do receiver principal; com o `Admin` o limite e o lock passam a ser os do grupo real, mas sem `Admin` o log de "broker arquiva" pode sair falso.
- Os relays param um de cada vez (sinalizar todos e depois dar `join` seria melhor).
- O `ackAll` marca como falha todos os records da partição com erro, inclusive os que o broker aceitou (só log e métrica ficam errados).
- Uma exceção do `commitSync` que escapa do `ackAll` não vira falha por mensagem.
- Mensagens seguradas não são soltas quando o relay para durante um backoff (voltam quando o lease vence).
- Se o construtor do receiver lançar depois de o consumer ter sido criado, o consumer vaza.
- O ack em lote passou a valer pelo starter também para SQS e Pub/Sub (efeito do conserto do `batchesAck` no `MessagingDestinations`).
