# ADR-0018: DelayRelay para retry persistente em brokers sem TTL

- Status: aceito (2026-12-02)
- Data: 2026-12-02

## Contexto

O nível 2 de retry (ADR-0002) tem três estratégias. `broker-delay` pede atraso
nativo no `nack`; `hold` segura a mensagem em memória; `retry-queues` copia a
mensagem para uma fila de espera cujo TTL a devolve à fila principal. Só a
última é persistente: sobrevive à queda da instância sem gastar entrega.

O Kafka não tem atraso nativo, nem TTL por record, nem devolução de uma fila
para outra. `retry-queues` não funciona sozinho: a cópia fica na faixa para
sempre. `hold` funciona, mas perde a espera numa queda e gasta uma entrega, e
no Kafka cada entrega conta contra o `group.share.delivery.count.limit` que
arquiva o record em silêncio (ADR-0012 do projeto).

## Decisão

Um `DelayRelay` genérico, sobre `MessageReceiver` e `MessageSender`, no
`messaging-inbox`. Cada faixa de `retry.delayed.queues` pode ganhar um
`RetryQueue.Relay(source, target)`: `source` é o receiver da faixa, `target` é
o destino principal. Sem `relay`, nada muda (o Rabbit segue com TTL).

- Uma thread platform por faixa, `inbox-<consumer>-relay-<atraso>`, com o mesmo
  ciclo de vida do `InboxConsumer` que a configurou (`start` e `stop`). Toda
  instância roda o seu, como os workers.
- Laço: `receive`; para cada mensagem, vencimento = `enqueuedAt + atraso da
  faixa`. Vencida: encaminha na hora, sem `keepAlive`. Não vencida: segura o
  lease com `keepAlive` e encaminha no vencimento. Encaminhar é enviar a cópia
  (corpo, atributos, `contentType`, `orderingKey`, `traceparent`, sem
  `deduplicationId`) ao destino principal e depois `ack`.
- Cada faixa tem atraso fixo, então as mensagens chegam quase em ordem de
  vencimento e o relay espera sempre a mais antiga.
- Falha no envio: `nack(0)` e uma espera de 1 s antes da próxima; a mensagem
  volta à faixa já vencida, e sem a espera um destino quebrado (ACL trocada,
  tópico apagado) giraria a faixa e gastaria as entregas do broker em segundos. Falha no `ack` depois do envio: log; a mensagem pode ser
  encaminhada duas vezes, nunca zero. A idempotência da inbox absorve.
- `stop`: para de receber e devolve as seguradas com `nack(0)`. Gasta uma
  entrega. O receiver da faixa recebe o sender de DLQ do consumer (quando há
  `dead-letter`): a proteção do adapter Kafka (`nack` na última entrega vira
  dead letter) cobre a última. Sem `dead-letter`, o broker arquiva em silêncio
  na última entrega.
- O relay não toca no handler do usuário.
- **O laço sobrevive a qualquer falha.** Uma exceção do ciclo (o source não
  abre, o `keepAlive` falha, erro do broker) é registrada e contada, o receiver
  é fechado e reaberto com espera crescente (1 s até 30 s). Um relay que morresse
  em silêncio deixaria as mensagens paradas na faixa enquanto a principal segue
  confirmando. O estado (`RelayStatus`: vivo, falhando, falhas) vai para o
  health `inboxRelays` (DOWN com falha ou thread ausente) e para o gauge
  `inbox.relay.failing`.
- **Id estável entre cópias.** A cópia do relay leva o `messageId` original como
  `deduplicationId`, e o Kafka o grava num header reservado e o devolve como
  `messageId` na leitura (como o Rabbit faz com o `message-id`). Assim a
  idempotência sem envelope reconhece a duplicata de um encaminhamento repetido,
  mesmo com a cópia em outro offset.
- **Validação no startup.** `relay: true` exige `dead-letter` no receiver (a
  mensagem que não volta a tempo vai para ela, nunca se perde) e um broker sem
  atraso nativo no `nack`.

## Consequências

- Vazão de uma faixa = records seguros por vez ÷ atraso. Cada record seguro
  é um lock do grupo (`group.share.partition.max.record.locks` no Kafka) e
  cada lock precisa de `RENEW` até vencer. O spike F10 não conseguiu medir o
  limite (o `RENEW` devolve o record no `poll`; ver o spike). O relay recebe até
  `max-messages-per-poll` por `receive`, mas o `keepAlive` do Kafka renova também o que
  cada `poll` extra traz (o receiver Kafka segura no máximo 200 records em
  mãos, medido no F10); o
  README da inbox limita o atraso das faixas no Kafka a o que o loadtest
  sustentar.
- Atrasos maiores que o lock do grupo dependem do `RENEW` do `keepAlive`
  (no Kafka, o receiver renova em segundo plano).
- Sem nova capability: quem liga o relay sabe que o broker precisa dele.
- Cada faixa com relay gasta uma thread e um receiver por instância.
