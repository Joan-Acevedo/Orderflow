# OrderFlow

> **Español:** el README principal está en español, en la rama [`main`](https://github.com/Joan-Acevedo/Orderflow/tree/main).
> This branch keeps the README in English. The ADRs, the plan, the code comments and the demo UI are in
> Spanish on both branches.

[![CI](https://github.com/Joan-Acevedo/Orderflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Joan-Acevedo/Orderflow/actions/workflows/ci.yml)

> Event-driven order processing where no message is lost, none is processed twice, and failures
> recover on their own — proven by chaos tests that run in CI.

Four Spring Boot services coordinate an order through RabbitMQ: reserve stock, charge a card,
confirm, or compensate. The domain is deliberately thin: there is no cart, catalog or checkout. The
code worth reading is the messaging underneath, and every guarantee it claims has a test that
breaks something real.

![One order, one trace: HTTP → outbox → RabbitMQ → four services](docs/img/jaeger-trace.png)

*One confirmed order in Jaeger: a single trace of 15 spans across the four services, rooted at the
`POST`, including the hops through each service's outbox.*

## The problem

Splitting a monolith into services that talk through messages creates four problems that did not
exist before. This repository is about those four problems, and each one has a mechanism and a
test.

| # | What goes wrong | Mechanism | Proven by |
|---|---|---|---|
| 1 | The order is saved but its event is never published, or the other way round | **Transactional outbox** drained with `FOR UPDATE SKIP LOCKED` and publisher confirms | [`OutboxAtomicityIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/OutboxAtomicityIT.java): the broker is down when the order is created, and the event goes out by itself when it comes back |
| 2 | The broker redelivers a message and the effect happens twice | **Idempotent consumer**: the dedupe mark and the business effect commit in one transaction | [`DuplicateDeliveryIT`](services/inventory-service/src/test/java/com/orderflow/inventory/infrastructure/DuplicateDeliveryIT.java): 50 parallel deliveries of one message, 1 stock reservation |
| 3 | A dependency fails and the message is lost, or blocks the queue | **Error classification, retry tiers, a DLQ and a circuit breaker** | [`RetryAndDlqIT`](services/payment-service/src/test/java/com/orderflow/payment/infrastructure/RetryAndDlqIT.java): the message walks the 4 retry tiers and lands in the DLQ with diagnostic headers |
| 4 | A step in the middle fails and the system is left inconsistent | **Choreographed saga** with compensation and a timeout | [`CompensationIT`](e2e-tests/src/test/java/com/orderflow/e2e/CompensationIT.java): a declined card releases the stock and cancels the order in under 30 s |

A fifth test holds the contracts together:
[`ContractComplianceTest`](libs/common-events/src/test/java/com/orderflow/events/ContractComplianceTest.java)
serializes an instance of every event type and validates it against its JSON Schema in
[`contracts/`](contracts/). It also fails if a type has no schema or a schema has no type, so a
record and its schema cannot drift apart. It does not catch an incompatible change made to both at
once. Review stops that one, under the versioning rules of
[ADR-008](docs/adr/ADR-008-version-en-el-type-y-gemelos-con-el-mismo-id.md): only a change that is
incompatible for the reader gets a `.v2`, and during the transition both versions of a fact share
one `id`, so the idempotent consumer keeps a single one.

## Architecture

```mermaid
flowchart LR
    client["Client<br/>curl · Bruno · k6 · demo.sh"] -->|"POST /api/v1/orders<br/>Idempotency-Key"| OS

    OS["order-service<br/>REST API · saga state<br/>DLQ admin"]
    MQ{{"RabbitMQ 4.3<br/>orderflow.events<br/>retry tiers · DLQs"}}
    IS["inventory-service<br/>stock reservations"]
    PS["payment-service<br/>simulated gateway<br/>circuit breaker"]
    NS["notification-service<br/>emails"]

    OS <-->|events| MQ
    MQ <--> IS
    MQ <--> PS
    MQ --> NS

    OS --- DB1[("order_db")]
    IS --- DB2[("inventory_db")]
    PS --- DB3[("payment_db")]
    NS --- DB4[("notification_db")]
    NS -->|SMTP| MP["Mailpit"]

    subgraph obs["Observability: every service exports traces and is scraped"]
      J["Jaeger<br/>OTLP traces"]
      PR["Prometheus"] --> G["Grafana"]
    end
```

| Queue | Consumer | Bound to |
|---|---|---|
| `q.inventory.order-created` | inventory-service | `order.created.v1`, `payment.failed.v1`, `order.timed_out.v1` |
| `q.payment.inventory-reserved` | payment-service | `inventory.reserved.v1`, `order.timed_out.v1` |
| `q.order.saga` | order-service | `inventory.#`, `payment.#` |
| `q.notification.order` | notification-service | `order.#` |

Each work queue has four retry tiers (`.retry.5s`, `.retry.30s`, `.retry.2m`, `.retry.10m`) and a
`.dlq`. Inventory, payment and order publish through their own outbox; notification only consumes.

- **No service reads another service's database.** The four databases live in one Postgres 17
  instance, each with its own user, and `libs/common-events` shares event DTOs only, never entities
  ([ADR-007](docs/adr/ADR-007-una-base-de-datos-por-servicio.md)).
- **`order-service` observes the saga, it does not command it.** It consumes every `inventory.*` and
  `payment.*` event to keep the order's state, and only publishes facts about the order. No event
  names its recipient ([ADR-004](docs/adr/ADR-004-coreografia-con-agregador-de-estado.md)).
- **`notification-service` was added last** and nobody else changed: it binds a queue to `order.#`.
  That is the point of publishing facts.
- **The RabbitMQ topology is declared in code**, never by hand in the UI.

### Happy path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant MQ as RabbitMQ
    participant I as inventory-service
    participant P as payment-service

    C->>O: POST /api/v1/orders (Idempotency-Key)
    Note over O: one TX: orders + idempotency_key + outbox_event
    O-->>C: 201 {status: PENDING}
    Note over O: OutboxPublisher, every 200 ms:<br/>SKIP LOCKED batch, publisher confirms, mark published
    O->>MQ: order.created.v1
    MQ->>I: order.created.v1
    Note over I: one TX: processed_message + stock_reservation + outbox_event
    I->>MQ: inventory.reserved.v1
    par
        MQ->>P: inventory.reserved.v1
    and
        MQ->>O: inventory.reserved.v1
        Note over O: PENDING → INVENTORY_RESERVED
    end
    Note over P: one TX: processed_message + payment + outbox_event<br/>(simulated gateway behind a circuit breaker)
    P->>MQ: payment.succeeded.v1
    MQ->>O: payment.succeeded.v1
    Note over O: INVENTORY_RESERVED → CONFIRMED
    O->>MQ: order.confirmed.v1
```

Every arrow into a service goes through the same `IdempotentHandler`, and every arrow out of one
goes through that service's outbox. No service publishes to the broker inside a business
transaction.

### Compensation: a declined card

```mermaid
sequenceDiagram
    autonumber
    participant P as payment-service
    participant MQ as RabbitMQ
    participant I as inventory-service
    participant O as order-service

    Note over P: amount ends in .13 → CARD_DECLINED (permanent, no retry)
    P->>MQ: payment.failed.v1 (CARD_DECLINED)
    par
        MQ->>O: payment.failed.v1
        Note over O: INVENTORY_RESERVED → COMPENSATING
    and
        MQ->>I: payment.failed.v1
        Note over I: one TX: reservation RESERVED → RELEASED,<br/>reserved → available, outbox_event
    end
    I->>MQ: inventory.released.v1 (reason CARD_DECLINED)
    MQ->>O: inventory.released.v1
    Note over O: COMPENSATING → CANCELLED (CARD_DECLINED)
    O->>MQ: order.cancelled.v1
```

Releasing a reservation that is already released is a no-op that acks without emitting anything
again ([ADR-015](docs/adr/ADR-015-compensacion-de-stock-idempotente-por-estado-de-la-reserva.md)).

**When nothing answers.** A job sweeps every 30 s for orders that have spent 2 minutes in `PENDING`
or `INVENTORY_RESERVED` and publishes `order.timed_out.v1`. Inventory releases the stock, or leaves
a tombstone if the reservation has not happened yet. Payment always leaves its own tombstone, so
that a late charge never reaches the gateway, and refunds a charge that already went through
(`payment.refunded.v1`). The charge and the timeout are serialized by a Postgres advisory lock per
order
([ADR-016](docs/adr/ADR-016-timeout-de-saga-con-job-shedlock-y-order-timed-out.md),
[ADR-017](docs/adr/ADR-017-reembolso-y-lapida-de-pago-serializados-por-cerrojo-consultivo.md)).

## Guarantees

| Guarantee | What it means here | Proven by |
|---|---|---|
| **No lost events** (at-least-once publishing) | An order and its event commit in the same transaction. The event reaches the broker after the commit, even if the broker was down at that moment. A row is marked published only after the broker confirms it. | `OutboxAtomicityIT`, `BrokerRestartChaosIT`, `PostgresOutageChaosIT` |
| **One business effect per message** | Duplicates are delivered, and absorbed: the mark in `processed_message` and the effect commit together. A business-key constraint backs it (`UNIQUE (order_id)` on reservations and payments). | `DuplicateDeliveryIT`, `ConsumerCrashChaosIT`, `DuplicateMessageChaosIT` |
| **One order per `Idempotency-Key`** | The same key and body return the same response. The same key with a different body returns `422`. | [`IdempotencyKeyIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/web/IdempotencyKeyIT.java) |
| **Failures are classified, never looped** | Transient errors climb 4 retry tiers (5 s, 30 s, 2 min, 10 min) and then go to the DLQ. Permanent ones (malformed JSON, a missing or unexpected type, failed validation) go to the DLQ on the first attempt, with the root cause in its headers. The saga queue is bound with wildcards, so it acks and drops event types it does not know. | `RetryAndDlqIT`, [`RetryTierIT`](libs/common-messaging/src/test/java/com/orderflow/messaging/retry/RetryTierIT.java), [`PoisonMessageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/PoisonMessageChaosIT.java) |
| **Out-of-order tolerance** | An event that arrives before its predecessor is retried. One that arrives after the order moved on is recorded as ignored and acked ([ADR-011](docs/adr/ADR-011-eventos-adelantados-y-tardios-en-la-saga.md)). | [`OrderTimelineIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/OrderTimelineIT.java), `SagaTransitionTest` |
| **Bounded eventual consistency** | Every order ends `CONFIRMED` or `CANCELLED` with a reason, unless a message it needs is in the DLQ (see below). The happy path closes in about half a second. An order stalled for 2 minutes is timed out and compensated. | `CompensationIT`, [`SagaTimeoutIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/SagaTimeoutIT.java), [`StalledSagaChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/StalledSagaChaosIT.java) |
| **A cancelled order is not left charged** | A timed-out order is refunded, or its late charge is refused, whichever wins the lock. | [`RefundOnTimeoutIT`](services/payment-service/src/test/java/com/orderflow/payment/infrastructure/RefundOnTimeoutIT.java), `StalledSagaChaosIT` |

### What it does not guarantee

- **Exactly-once delivery.** No end-to-end system has it. OrderFlow delivers at least once and
  makes the effect idempotent. If a publisher confirm is lost, the event is published again, on
  purpose ([ADR-002](docs/adr/ADR-002-outbox-transaccional-y-skip-locked.md),
  [ADR-003](docs/adr/ADR-003-estrategia-de-idempotencia.md)).
  [ADR-006](docs/adr/ADR-006-al-menos-una-vez-con-efecto-idempotente.md) lists the five ways a
  message gets repeated here, and which tests provoke them.
- **Ordering.** Neither global nor per order. `SKIP LOCKED`, backoff and retry tiers all reorder
  events, and consumers are written to tolerate it.
- **Exactly-once emails.** An email cannot commit with a database row. If the process dies between
  the SMTP `250 OK` and the commit, the customer gets the email twice
  ([ADR-022](docs/adr/ADR-022-email-at-least-once-dentro-de-la-transaccion-del-consumidor.md)).
- **Progress while the broker is down.** Events wait in the outbox for as long as the outage lasts.
  A long one lets the saga timeout cancel orders, and their compensation runs when the broker is
  back.
- **Automatic recovery from the DLQ.** Dead letters wait for a person to replay them
  (`POST /api/v1/admin/dlq/{queue}/replay`). A compensation stuck in the DLQ leaves its order in
  `COMPENSATING` until then, because the timeout does not watch that state.
- **High availability.** There is one replica of each service, one RabbitMQ node with classic
  durable queues, and one Postgres instance for the four databases. It survives restarts and
  recreated containers, not the loss of a node's disk.

### The classic RabbitMQ footgun

`default-requeue-rejected: true` plus an exception that never goes away is an infinite loop at full
speed: the broker hands the message back, the consumer fails again, forever, and the queue behind
it stops moving. Spring AMQP defaults to requeueing rejected messages. OrderFlow acks manually,
never requeues, and routes every failure through the classifier instead. That rule is not just
configuration:
[`ListenerInvariantsVerifier`](libs/common-messaging/src/main/java/com/orderflow/messaging/listener/ListenerInvariantsVerifier.java)
refuses to start a service whose ack mode is not `manual` or whose requeue is not `false`, and
leaving them undeclared also counts as a violation.

## How it works

**Transactional outbox** ([ADR-002](docs/adr/ADR-002-outbox-transaccional-y-skip-locked.md)).
The use case writes the aggregate and an `outbox_event` row in one transaction. A publisher polls
every 200 ms with `SELECT … FOR UPDATE SKIP LOCKED LIMIT 100`, so several instances never take the
same rows. It publishes each event as `PERSISTENT` and waits for the publisher confirm on the very
channel it used. Only then does it mark the row. A failure leaves the row pending with exponential
backoff. CDC with Debezium was rejected: it would add Kafka Connect only to show the same pattern.

**Idempotent consumer** ([ADR-003](docs/adr/ADR-003-estrategia-de-idempotencia.md)). Every listener
calls `IdempotentHandler`, which runs
`INSERT INTO processed_message … ON CONFLICT DO NOTHING` and the effect in the same transaction.
When two deliveries race, Postgres blocks the second insert on the first one's uncommitted row and
then inserts nothing. The key is `(consumer_name, message_id)`, because one event is consumed by
several services and each must process it once.

**Retries and the DLQ** ([ADR-005](docs/adr/ADR-005-un-escalon-de-retry-es-una-cola.md),
[ADR-010](docs/adr/ADR-010-clasificacion-de-errores.md),
[ADR-012](docs/adr/ADR-012-copia-a-la-dlq-con-headers-de-diagnostico.md)). Each retry tier is its
own queue with a fixed TTL. A single queue with per-message TTLs would block a 5-second retry behind
a 10-minute one, because RabbitMQ only expires messages at the head of a queue. The original message
is acked only once the broker confirms that the copy is in the next tier, or in the DLQ. The DLQ copy
carries `x-death-reason`, the root cause's class and message, a trimmed stack trace and the original
routing. The DLQs have no consumer, so they pile up where metrics and the alert can see them. Peek
and replay go through `order-service`
([ADR-013](docs/adr/ADR-013-replay-de-la-dlq-a-su-cola-de-trabajo.md)).

**Circuit breaker** ([ADR-014](docs/adr/ADR-014-circuit-breaker-del-gateway-de-pago.md)).
Resilience4j wraps the payment gateway. Only signs of an unhealthy gateway count as failures: a
declined card is a healthy answer. With the circuit open, the payment goes to the next retry tier
instead of hammering the gateway.

**Saga** ([ADR-004](docs/adr/ADR-004-coreografia-con-agregador-de-estado.md),
[ADR-011](docs/adr/ADR-011-eventos-adelantados-y-tardios-en-la-saga.md)). Each event is a
transition with a source and a target state, validated in the pure-Java domain. The ADR records
what choreography cost (context copied into events, early events, a timeout compensation spread
over three services) and when to switch to an orchestrator.

**Trace continuity** ([ADR-019](docs/adr/ADR-019-traza-en-headers-amqp-con-micrometer-tracing.md),
[ADR-020](docs/adr/ADR-020-contexto-de-traza-guardado-en-el-outbox-y-restaurado-al-publicar.md)).
The outbox breaks traces: the publisher is a later job on another thread. So the appender stores the
active `traceparent` in the outbox row, and the publisher restores it as the parent of an
`outbox publish` span that covers the send and the confirm. Without that, an order is five
disconnected traces. With it, it is the one in the screenshot above.

## How I broke it

### On purpose: the naive consumer

The branch
[`how-i-broke-it/naive-consumer`](https://github.com/Joan-Acevedo/Orderflow/tree/how-i-broke-it/naive-consumer)
holds a single commit that is never merged:
[`669634f`](https://github.com/Joan-Acevedo/Orderflow/commit/669634f505288d4b1a9004aceb29d20f215aa8db).
It replaces the idempotent handler with what a first version usually looks like:

```java
if (store.isProcessed(consumerName, messageId)) {   // 1. check
    return false;
}
effect.run();                                       // 2. act, in the use case's own transaction
store.tryMark(consumerName, messageId);             // 3. mark, in another one
```

It also removes the second line of defense: the "does this order already have a reservation?"
check and the `UNIQUE (order_id)` constraint. With those in place, the constraint would have stopped
this particular duplicate. Without them, nothing does. Each of the three steps looks reasonable on
its own. `DuplicateDeliveryIT`, unchanged, failed on all 4 runs:

```
DuplicateDeliveryIT > mismoMessageId_entregado50VecesEnParalelo_produceUnSoloEfectoY49Duplicados() FAILED
    org.opentest4j.AssertionFailedError: [una sola entrega produce efecto]
    expected: 1.0
     but was: 2.0
```

The assertion reads "a single delivery produces an effect". The listener starts with two
consumers. Both read "not processed" before either one has written its mark, so the same order
reserves its stock twice.

On `main`, the mark and the effect commit in one transaction with
`INSERT … ON CONFLICT DO NOTHING`. The second delivery's insert blocks on the first one's
uncommitted row and then inserts nothing. Postgres settles the race, not Java.

### By accident: bugs found along the way

| What broke | How it was found | Fix |
|---|---|---|
| **The outbox marked a lost event as published.** If the channel closed between the send and the wait for the confirm, Spring's channel proxy quietly opened a new one. A channel with nothing pending "confirms" everything, so the row was marked and the event was gone. | An intermittent `OutboxPublisherIT` failure in CI | [`d61f6bd`](https://github.com/Joan-Acevedo/Orderflow/commit/d61f6bd9b5211012e8292df85916ad448289c204): wait for the confirm on the real channel the message left on |
| **Customers charged for orders that never confirmed.** Once retries existed, `payment.succeeded` could arrive while `inventory.reserved` waited in a retry tier. The saga ignored it as an invalid transition, and the order stayed `INVENTORY_RESERVED`. | Reviewing the saga when the retry tiers landed | [`69a30fb`](https://github.com/Joan-Acevedo/Orderflow/commit/69a30fb82d7795df53ded0d77aff41a92fbcd414): an event is a transition with a source state. Early events are retried and late ones are ignored |
| **A timed-out order could still be charged.** payment-service could process a queued reservation after the timeout had cancelled the order. | Recorded as a known limit in ADR-016 when the timeout shipped | [`153d92a`](https://github.com/Joan-Acevedo/Orderflow/commit/153d92a27ddc055ef72e1a5a01f12f34f4b48dcf): refund or tombstone, serialized with the charge by an advisory lock |
| **The load test passed while the saga fell behind.** With payment-service handling 0.67 orders/s against 1/s arriving, k6 exited with 0, because no order waited long enough to time out. | Reviewing the k6 branch | [`d2e33c5`](https://github.com/Joan-Acevedo/Orderflow/commit/d2e33c5a3f4b644d4545bd984238947eeff81ef9): the run fails unless the saga closes within 30 s of the last `POST` |
| **The orders counter would have vanished from the dashboard.** `_created` is a reserved OpenMetrics suffix, and the Prometheus client strips it. | `MetricsContractIT`, on its first run | [`9353abc`](https://github.com/Joan-Acevedo/Orderflow/commit/9353abc7c0dd5d82cde4bd069c297d6fc4fabfa2): the counter is `orderflow.orders` |

## Evidence

### Load: 500 orders per minute

[`tools/k6/create-orders.js`](tools/k6/create-orders.js) runs k6 in an open model: 1 minute of
ramp-up, then 10 minutes at 500 orders/min, with one order in 20 declined so that it goes through
compensation. The run fails if the `POST` p95 reaches 200 ms, if more than 1 % of requests fail, if
k6 cannot launch an order on time, or if the saga has not closed every order within 30 s of the last
`POST` ([ADR-023](docs/adr/ADR-023-carga-en-modelo-abierto-con-k6-y-la-saga-al-dia-como-umbral.md)).
That last threshold was added in review, after the two runs below. Their script measured the same
thing without failing on it.

| | Tracing at 100 % | Tracing off | Threshold |
|---|---|---|---|
| `POST` p50 / p95 / p99 | 9.9 / **12.7** / 16.4 ms | 9.8 / **12.6** / 15.8 ms | p95 < 200 ms |
| Failed `POST`s in the sustained phase | 0 of 5000 | 0 of 5001 | < 1 % |
| Orders created / confirmed / cancelled (`CARD_DECLINED`) | 5249 / 4986 / 263 | 5250 / 4986 / 264 | — |
| Saga closed after the last `POST` | ≤ 6 s | ≤ 3 s | < 30 s |
| Timed out / out of stock / dead-lettered | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| Confirmed saga: mean / p95 | 0.465 / 0.63 s | 0.400 / 0.55 s | — |
| Max outbox lag | 0.28 s | 0.25 s | — |

Tracing at 100 % does not move the `POST`, but adds about 65 ms to the saga. These numbers come from
one machine (Ryzen 5 9600X, Docker Desktop on Windows) with the services as jars on the host. A later
run against the containers gave a `POST` p95 of 5.8 ms, because k6 no longer goes through Docker
Desktop's port forwarding. The full report, including the runs that were made to fail on purpose, is
in [`docs/carga-k6.md`](docs/carga-k6.md) (Spanish).

![Grafana dashboard during a 500 orders/min k6 run](docs/img/grafana-dashboard.png)

*The versioned Grafana dashboard (panel titles in Spanish) during a k6 run against the containers
on 2026-12-23. In that run k6 measured 5251 orders, 264 of them declined and compensated, a `POST`
p95 of 7.7 ms, and the saga closed 5 s after the last `POST`. Work queues stay empty, nothing is retried and the circuit
breaker stays closed. On the left, the 22 s spike in saga duration is the demo's broker-stopped
order from a minute earlier. The payment and saga DLQs each hold 17 poison messages left by earlier
`demo.sh` runs. That is above the threshold of 10 (the red line), so `DeadLetterQueueBacklog` fires
for both. None of them came from the load run.*

### The demo

[`tools/demo/demo.sh`](tools/demo/demo.sh) starts the stack from the real images and runs four
flows in about 21 s. Each flow has a deadline and checks its outcome. It exits with 1 if a flow does
not reach it, and with 2 if the stack does not come up.

| Flow | What it checks | Last run |
|---|---|---|
| Happy path | `CONFIRMED`; the same `POST` with the same `Idempotency-Key` returns the same order; 2 emails in Mailpit; a link to the trace | `CONFIRMED` in 1153 ms |
| Declined card (`19.13`) | `CANCELLED` with `payment.failed.v1`, `inventory.released.v1` and `CARD_DECLINED` in the timeline; the stock is back to its value before the order | `CANCELLED` in 1162 ms |
| Poison message | a truncated `inventory.reserved.v1` reaches both DLQs on the first attempt, with `deathReason=permanent`, `x-retry-count=0` and Jackson's root cause | both DLQs, no retry |
| Broker stopped | with RabbitMQ stopped, the `POST` returns `201` and the event waits in `outbox_event`; when the broker is back, the order confirms with nobody touching anything | `CONFIRMED` 6.1 s after the broker returned |

### Chaos suite

The `*ChaosIT` classes in [`e2e-tests`](e2e-tests/src/test/java/com/orderflow/e2e/) run the four
services against real Postgres and RabbitMQ containers, **with the production configuration**:
real outbox backoff, real retry tiers and the real timeout job. CI runs them in their own job on
every pull request ([ADR-018](docs/adr/ADR-018-suite-de-caos-sobre-la-pila-e2e.md)).

| Scenario | Test | How it breaks | What must hold |
|---|---|---|---|
| Broker down mid-flow | [`BrokerRestartChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/BrokerRestartChaosIT.java) | `docker stop` of RabbitMQ with 5 orders in flight, and 5 more created while it is down | all 10 reach `CONFIRMED`, with one effect in each service |
| Consumer dies between commit and ack | [`ConsumerCrashChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/ConsumerCrashChaosIT.java) | payment charges and commits, then its channel closes instead of acking | the redelivery is detected as a duplicate: one charge |
| Postgres down | [`PostgresOutageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/PostgresOutageChaosIT.java) | `docker stop` of Postgres while publishing, and while consuming | pending events go out when it returns; consumers fail as transient and charge once; every order reaches `CONFIRMED` |
| Duplicate on purpose | [`DuplicateMessageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/DuplicateMessageChaosIT.java) | the real `inventory.reserved.v1` from the outbox, published 20 times | 20 duplicates counted in payment and in the saga, one charge |
| Poison message | [`PoisonMessageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/PoisonMessageChaosIT.java) | truncated JSON with a valid type | both DLQs on the first attempt, no retries, the next order goes through |
| Stalled saga | [`StalledSagaChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/StalledSagaChaosIT.java) | payment-service is shut down, and SQL backdates the order's last transition by 3 minutes | the real timeout job cancels it, and when payment comes back no charge is left unrefunded |

## Run it

You need Docker with Compose v2. Java 21 is only needed to run the tests: the images compile inside
Docker ([ADR-024](docs/adr/ADR-024-imagenes-con-dockerfile-multi-etapa-y-demo-contra-el-compose.md)).

```bash
docker compose -f infra/docker-compose.yml up -d --build --wait   # first build: about 2 min
tools/demo/demo.sh                                                 # the four flows (bash; Git Bash on Windows)
```

| | |
|---|---|
| Demo UI (in Spanish): buy, follow the order with its stock and emails, and trigger duplicates, a poison message, an open circuit and a DLQ replay | <http://localhost:8180> |
| order-service API | <http://localhost:8181> |
| Jaeger | <http://localhost:16686> |
| Grafana (dashboard as home page, anonymous read-only) | <http://localhost:3000> |
| Prometheus, with the DLQ alert | <http://localhost:9090/alerts> |
| RabbitMQ management (`orderflow` / `orderflow-local`) | <http://localhost:15672> |
| Mailpit | <http://localhost:8025> |

Create an order by hand and read its timeline:

```bash
curl -s -X POST http://localhost:8181/api/v1/orders \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: my-first-order' \
  -d '{"customerId":"c0ffee00-0000-4000-8000-000000000001","currency":"EUR",
       "lines":[{"sku":"SKU-001","qty":1,"unitPrice":25.00}]}'

curl -s http://localhost:8181/api/v1/orders/<id>/events
```

Or explore the API with the [Bruno](https://www.usebruno.com/) collection in
[`tools/bruno/`](tools/bruno/): open the folder in Bruno and pick the `local` environment. It
walks the happy path with its idempotency, the three failed outcomes (two of them compensated),
the API errors, DLQ admin and the actuator. Requests that wait for the saga poll the order before they
are sent, so what you see is the outcome. Every request checks what it shows, and the whole
collection runs from the terminal
([ADR-025](docs/adr/ADR-025-coleccion-de-bruno-en-yaml-que-espera-a-la-saga.md)):

```bash
cd tools/bruno && npx --yes @usebruno/cli@4.4.0 run -r --env local --exclude-tags modifica-broker
```

That runs 23 requests in about 5 s. The tag leaves out the one request that changes the broker: a
DLQ replay.

The payment simulator decides by amount, so every outcome can be reproduced: `.13` is a declined
card, `.77` is insufficient funds, and `.99` and amounts above 5000 exercise the retry tiers and the
circuit breaker
([rules](services/payment-service/src/main/resources/application.yml)).

Tests and load:

```bash
./gradlew build            # unit + integration tests; Testcontainers needs Docker running
./gradlew chaosTest        # the chaos suite: slow, it runs with production timings
tools/k6/run.sh my-run     # 500 orders/min for 10 min against the compose stack
```

CI runs `lint`, `build-test` and `chaos` on every pull request. There is no H2 anywhere: every test
that touches SQL runs against Postgres 17 in a container, and the build refuses to resolve an
embedded database.

## Repository layout

```
libs/
  common-events/      CloudEvents envelope, event records, ULID ids. No Spring web, no JPA
  common-messaging/   outbox, IdempotentHandler, topology, classifier, retry/DLQ, tracing
  common-testing/     Testcontainers base class, fixtures, Awaitility helpers, ArchUnit rules
services/
  order-service/      domain/ (pure Java) → application/ (use cases) → infrastructure/
  inventory-service/
  payment-service/
  notification-service/
e2e-tests/            the four services in one JVM, the happy path and the chaos suite
contracts/            JSON Schema of every event, versioned in the type (order.created.v1)
web/                  demo UI: static files and the nginx proxy in front of the API
infra/                compose, Postgres init, Prometheus rules, Grafana dashboards
tools/                demo.sh, Bruno collection, k6, git hooks
docs/                 ADRs, plan, load report
```

## Decisions

Every choice that had a real alternative has an ADR in [`docs/adr/`](docs/adr/). The ADRs are
written in Spanish and are not translated. The table below sums up each decision in English.

| ADR | Decision |
|---|---|
| [000](docs/adr/ADR-000-version-de-spring-boot-y-gradle.md) | Spring Boot 3.5 and Gradle 8.14 rather than Boot 4: zero friction with the ecosystem |
| [001](docs/adr/ADR-001-rabbitmq-como-broker.md) | RabbitMQ rather than Kafka |
| [002](docs/adr/ADR-002-outbox-transaccional-y-skip-locked.md) | Transactional outbox drained with `FOR UPDATE SKIP LOCKED` |
| [003](docs/adr/ADR-003-estrategia-de-idempotencia.md) | Dedupe by `(consumer_name, message_id)` in the effect's transaction |
| [004](docs/adr/ADR-004-coreografia-con-agregador-de-estado.md) | Choreography, with `order-service` observing instead of commanding |
| [005](docs/adr/ADR-005-un-escalon-de-retry-es-una-cola.md) | One queue per retry tier, with a fixed TTL |
| [006](docs/adr/ADR-006-al-menos-una-vez-con-efecto-idempotente.md) | At-least-once on every hop, an idempotent effect, and no exactly-once or ordering promise |
| [007](docs/adr/ADR-007-una-base-de-datos-por-servicio.md) | One database per service, in a single Postgres instance |
| [008](docs/adr/ADR-008-version-en-el-type-y-gemelos-con-el-mismo-id.md) | The version lives in the `type`; only reader-breaking changes get a `.v2`, whose twin shares the `id` |
| [009](docs/adr/ADR-009-contexto-de-saga-en-los-eventos.md) | Each saga event carries the context the next step needs |
| [010](docs/adr/ADR-010-clasificacion-de-errores.md) | One classifier decides what is retried; when in doubt, it is transient |
| [011](docs/adr/ADR-011-eventos-adelantados-y-tardios-en-la-saga.md) | Early events are retried, late ones are ignored |
| [012](docs/adr/ADR-012-copia-a-la-dlq-con-headers-de-diagnostico.md) | The DLQ gets a confirmed copy with diagnostic headers |
| [013](docs/adr/ADR-013-replay-de-la-dlq-a-su-cola-de-trabajo.md) | Replay returns a message only to the queue that failed |
| [014](docs/adr/ADR-014-circuit-breaker-del-gateway-de-pago.md) | The circuit breaker counts only an unhealthy gateway as a failure |
| [015](docs/adr/ADR-015-compensacion-de-stock-idempotente-por-estado-de-la-reserva.md) | Stock release is idempotent through the reservation's state |
| [016](docs/adr/ADR-016-timeout-de-saga-con-job-shedlock-y-order-timed-out.md) | A ShedLock job times out stalled sagas with `order.timed_out.v1` |
| [017](docs/adr/ADR-017-reembolso-y-lapida-de-pago-serializados-por-cerrojo-consultivo.md) | Refund or tombstone, serialized with the charge by an advisory lock |
| [018](docs/adr/ADR-018-suite-de-caos-sobre-la-pila-e2e.md) | The chaos suite breaks the e2e stack with the production configuration |
| [019](docs/adr/ADR-019-traza-en-headers-amqp-con-micrometer-tracing.md) | The trace crosses the broker in the AMQP `traceparent` header |
| [020](docs/adr/ADR-020-contexto-de-traza-guardado-en-el-outbox-y-restaurado-al-publicar.md) | The outbox stores the trace context and the publisher restores it |
| [021](docs/adr/ADR-021-metricas-por-scrape-de-prometheus-y-alerta-de-dlq-como-regla-probada.md) | Prometheus scraping, and a DLQ alert tested with `promtool` |
| [022](docs/adr/ADR-022-email-at-least-once-dentro-de-la-transaccion-del-consumidor.md) | Emails are at-least-once, sent inside the consumer's transaction |
| [023](docs/adr/ADR-023-carga-en-modelo-abierto-con-k6-y-la-saga-al-dia-como-umbral.md) | Load in an open model, sustained only if the saga keeps up |
| [024](docs/adr/ADR-024-imagenes-con-dockerfile-multi-etapa-y-demo-contra-el-compose.md) | A multi-stage Dockerfile, and the demo runs against those images |
| [025](docs/adr/ADR-025-coleccion-de-bruno-en-yaml-que-espera-a-la-saga.md) | The API collection is Bruno in YAML, and it waits for the saga before asserting |
| [026](docs/adr/ADR-026-domain-vigilado-con-archunit-y-bases-embebidas-rechazadas-por-gradle.md) | An ArchUnit allowlist keeps `domain/` on the JDK, and Gradle rejects embedded databases |
| [027](docs/adr/ADR-027-front-de-prueba-estatico-tras-nginx-y-stock-de-solo-lectura.md) | A minimal demo UI: static files behind an nginx proxy, plus one read-only stock endpoint |

## AI-assisted development setup

This repository was built with Claude Code, and its configuration is committed as part of the
project. [`CLAUDE.md`](CLAUDE.md) lists ten invariants: no publishing inside a business
transaction, every listener through `IdempotentHandler`, manual ack, money in `BigDecimal`, and so
on. Violating one is a bug, not a matter of style. The hooks in [`.claude/hooks/`](.claude/hooks/)
check part of them mechanically, and the rest is left to review and tests:

- `check-invariants` re-reads each Java or YAML file right after it is edited and sends back
  auto-ack, requeue, H2, `double` for money, `LocalDateTime`, Spring imports in `domain/` and direct
  `rabbitTemplate.send` outside the messaging library.
- `guard-files` blocks edits to an existing Flyway migration and enforces Flyway's naming.
- `guard-bash` blocks force pushes, `git commit --no-verify` and pushes that name `main`. A git
  `pre-push` hook in [`tools/git-hooks/`](tools/git-hooks/) refuses any push to `main` once
  `core.hooksPath` points at it, with `ALLOW_MAIN_PUSH=1` as the explicit escape.
- `verify-build` formats and compiles the main sources when a turn ends, and sends the error back if
  the build breaks.

The hooks only see what the agent edits, so the build also checks two of the invariants
([ADR-026](docs/adr/ADR-026-domain-vigilado-con-archunit-y-bases-embebidas-rechazadas-por-gradle.md)):

- **`domain/` depends only on the JDK and on itself.** An ArchUnit rule enforces it in each
  service's `ArquitecturaTest`. It is an allowlist, so it also catches the event contract or a
  dependency on `application/`.
- **No embedded database.** The convention plugin rejects H2, HSQLDB and Derby. If one reaches any
  classpath, directly or transitively, Gradle refuses to resolve it.

[Subagents](.claude/agents/) cover the recurring jobs: running and fixing the Testcontainers
suite, debugging stuck messages, reviewing a diff against the invariants, writing ADRs and Flyway
migrations. The point is not that an AI wrote code. The rules that make the system correct are
written down where a tool can enforce them.

## Known limitations and next steps

- A coverage threshold and secret scanning in CI are out of scope. JaCoCo writes its reports on
  every build, but nothing fails on them, and there is no `gitleaks` job.
- `processed_message` grows forever: `purgeOlderThan` exists and is tested, but nothing schedules
  it.
- With the broker stopped inside the compose network, the connection is not refused. The outbox
  publisher waits up to 60 s, the client's default connection timeout, before it can retry. No event
  is lost, but setting `spring.rabbitmq.connection-timeout` is still pending.
- The chaos suite stops containers and closes Spring contexts. A `docker kill` of a service
  container, now that images exist, is still pending, and so is a CI smoke test of the images.
- Nothing in the build checks that a listener goes through `IdempotentHandler` (invariant 2). The
  payment simulator does not dedupe a repeated charge by `orderId`, as a real provider would
  ([ADR-006](docs/adr/ADR-006-al-menos-una-vez-con-efecto-idempotente.md)).
- Next evolutions: quorum queues, Spring Boot 4 (ADR-000), and a CI check that compares each
  published schema with the one on `main`
  ([ADR-008](docs/adr/ADR-008-version-en-el-type-y-gemelos-con-el-mismo-id.md)).

## Stack

Java 21 · Spring Boot 3.5 · Spring AMQP · RabbitMQ 4.3 · PostgreSQL 17 · Flyway · Resilience4j ·
ShedLock · Micrometer Tracing (OpenTelemetry) → Jaeger · Prometheus · Grafana · Mailpit · k6 ·
JUnit 5 · Testcontainers · Awaitility · Gradle (Kotlin DSL) · GitHub Actions
