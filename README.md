# OrderFlow

> **Reading in English?** This README is in Spanish. Switch to the
> [`english`](https://github.com/Joan-Acevedo/Orderflow/tree/english) branch for the English version.

[![CI](https://github.com/Joan-Acevedo/Orderflow/actions/workflows/ci.yml/badge.svg)](https://github.com/Joan-Acevedo/Orderflow/actions/workflows/ci.yml)

> Procesamiento de órdenes dirigido por eventos en el que ningún mensaje se pierde, ninguno se
> procesa dos veces y los fallos se recuperan solos, demostrado con tests de caos que corren en CI.

Cuatro servicios de Spring Boot coordinan una orden a través de RabbitMQ: reservan stock, cobran la
tarjeta y confirman, o compensan. El dominio es pobre a propósito: no hay carrito, catálogo ni
checkout. El código que vale la pena leer es la mensajería que hay debajo, y cada garantía que
promete tiene un test que rompe algo real.

![Una orden, una traza: HTTP → outbox → RabbitMQ → cuatro servicios](docs/img/jaeger-trace.png)

*Una orden confirmada en Jaeger: una sola traza de 15 spans a través de los cuatro servicios, con
raíz en el `POST` y con los saltos por el outbox de cada servicio incluidos.*

## El problema

Partir un monolito en servicios que se hablan por mensajes crea cuatro problemas que antes no
existían. Este repositorio trata de esos cuatro problemas, y cada uno tiene un mecanismo y un test.

| # | Qué sale mal | Mecanismo | Lo demuestra |
|---|---|---|---|
| 1 | La orden se guarda pero su evento nunca se publica, o al revés | **Outbox transaccional** que se vacía con `FOR UPDATE SKIP LOCKED` y publisher confirms | [`OutboxAtomicityIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/OutboxAtomicityIT.java): el broker está caído cuando se crea la orden, y el evento sale solo cuando vuelve |
| 2 | El broker reentrega un mensaje y el efecto ocurre dos veces | **Consumidor idempotente**: la marca de deduplicación y el efecto de negocio comitean en una sola transacción | [`DuplicateDeliveryIT`](services/inventory-service/src/test/java/com/orderflow/inventory/infrastructure/DuplicateDeliveryIT.java): 50 entregas en paralelo de un mensaje, 1 reserva de stock |
| 3 | Una dependencia falla y el mensaje se pierde, o bloquea la cola | **Clasificación de errores, escalones de retry, una DLQ y un circuit breaker** | [`RetryAndDlqIT`](services/payment-service/src/test/java/com/orderflow/payment/infrastructure/RetryAndDlqIT.java): el mensaje recorre los 4 escalones de retry y acaba en la DLQ con headers de diagnóstico |
| 4 | Un paso intermedio falla y el sistema queda inconsistente | **Saga coreografiada** con compensación y timeout | [`CompensationIT`](e2e-tests/src/test/java/com/orderflow/e2e/CompensationIT.java): una tarjeta rechazada libera el stock y cancela la orden en menos de 30 s |

Un quinto test mantiene coherentes los contratos:
[`ContractComplianceTest`](libs/common-events/src/test/java/com/orderflow/events/ContractComplianceTest.java)
serializa una instancia de cada tipo de evento y la valida contra su JSON Schema en
[`contracts/`](contracts/). También falla si un tipo no tiene esquema o un esquema no tiene tipo, así
que un record y su esquema no pueden divergir. No detecta un cambio incompatible hecho en los dos a
la vez. Ese lo para la revisión, con las reglas de versionado de
[ADR-008](docs/adr/ADR-008-version-en-el-type-y-gemelos-con-el-mismo-id.md): solo un cambio
incompatible para el lector recibe un `.v2`, y durante la transición las dos versiones de un hecho
comparten un mismo `id`, de modo que el consumidor idempotente se queda con una sola.

## Arquitectura

```mermaid
flowchart LR
    client["Cliente<br/>curl · Bruno · k6 · demo.sh"] -->|"POST /api/v1/orders<br/>Idempotency-Key"| OS

    OS["order-service<br/>API REST · estado de la saga<br/>administración de la DLQ"]
    MQ{{"RabbitMQ 4.3<br/>orderflow.events<br/>escalones de retry · DLQ"}}
    IS["inventory-service<br/>reservas de stock"]
    PS["payment-service<br/>gateway simulado<br/>circuit breaker"]
    NS["notification-service<br/>emails"]

    OS <-->|eventos| MQ
    MQ <--> IS
    MQ <--> PS
    MQ --> NS

    OS --- DB1[("order_db")]
    IS --- DB2[("inventory_db")]
    PS --- DB3[("payment_db")]
    NS --- DB4[("notification_db")]
    NS -->|SMTP| MP["Mailpit"]

    subgraph obs["Observabilidad: cada servicio exporta trazas y expone métricas"]
      J["Jaeger<br/>trazas OTLP"]
      PR["Prometheus"] --> G["Grafana"]
    end
```

| Cola | Consumidor | Enlazada a |
|---|---|---|
| `q.inventory.order-created` | inventory-service | `order.created.v1`, `payment.failed.v1`, `order.timed_out.v1` |
| `q.payment.inventory-reserved` | payment-service | `inventory.reserved.v1`, `order.timed_out.v1` |
| `q.order.saga` | order-service | `inventory.#`, `payment.#` |
| `q.notification.order` | notification-service | `order.#` |

Cada cola de trabajo tiene cuatro escalones de retry (`.retry.5s`, `.retry.30s`, `.retry.2m`,
`.retry.10m`) y una `.dlq`. Inventory, payment y order publican por su propio outbox; notification
solo consume.

- **Ningún servicio lee la base de datos de otro.** Las cuatro bases viven en una sola instancia de
  Postgres 17, cada una con su propio usuario, y `libs/common-events` solo comparte DTOs de evento,
  nunca entidades ([ADR-007](docs/adr/ADR-007-una-base-de-datos-por-servicio.md)).
- **`order-service` observa la saga, no la dirige.** Consume todos los eventos `inventory.*` y
  `payment.*` para mantener el estado de la orden, y solo publica hechos sobre la orden. Ningún
  evento nombra a su destinatario
  ([ADR-004](docs/adr/ADR-004-coreografia-con-agregador-de-estado.md)).
- **`notification-service` se añadió el último** y nadie más cambió: enlaza una cola a `order.#`.
  Para eso sirve publicar hechos.
- **La topología de RabbitMQ se declara en código**, nunca a mano en la UI.

### Camino feliz

```mermaid
sequenceDiagram
    autonumber
    participant C as Cliente
    participant O as order-service
    participant MQ as RabbitMQ
    participant I as inventory-service
    participant P as payment-service

    C->>O: POST /api/v1/orders (Idempotency-Key)
    Note over O: una TX: orders + idempotency_key + outbox_event
    O-->>C: 201 {status: PENDING}
    Note over O: OutboxPublisher, cada 200 ms:<br/>lote SKIP LOCKED, publisher confirms, marca como publicado
    O->>MQ: order.created.v1
    MQ->>I: order.created.v1
    Note over I: una TX: processed_message + stock_reservation + outbox_event
    I->>MQ: inventory.reserved.v1
    par
        MQ->>P: inventory.reserved.v1
    and
        MQ->>O: inventory.reserved.v1
        Note over O: PENDING → INVENTORY_RESERVED
    end
    Note over P: una TX: processed_message + payment + outbox_event<br/>(gateway simulado tras un circuit breaker)
    P->>MQ: payment.succeeded.v1
    MQ->>O: payment.succeeded.v1
    Note over O: INVENTORY_RESERVED → CONFIRMED
    O->>MQ: order.confirmed.v1
```

Toda flecha que entra en un servicio pasa por el mismo `IdempotentHandler`, y toda flecha que sale
de uno pasa por el outbox de ese servicio. Ningún servicio publica en el broker dentro de una
transacción de negocio.

### Compensación: una tarjeta rechazada

```mermaid
sequenceDiagram
    autonumber
    participant P as payment-service
    participant MQ as RabbitMQ
    participant I as inventory-service
    participant O as order-service

    Note over P: el importe acaba en .13 → CARD_DECLINED (permanente, sin retry)
    P->>MQ: payment.failed.v1 (CARD_DECLINED)
    par
        MQ->>O: payment.failed.v1
        Note over O: INVENTORY_RESERVED → COMPENSATING
    and
        MQ->>I: payment.failed.v1
        Note over I: una TX: reserva RESERVED → RELEASED,<br/>reservado → disponible, outbox_event
    end
    I->>MQ: inventory.released.v1 (motivo CARD_DECLINED)
    MQ->>O: inventory.released.v1
    Note over O: COMPENSATING → CANCELLED (CARD_DECLINED)
    O->>MQ: order.cancelled.v1
```

Liberar una reserva que ya está liberada no hace nada: se confirma el mensaje (ack) sin volver a
emitir ningún evento
([ADR-015](docs/adr/ADR-015-compensacion-de-stock-idempotente-por-estado-de-la-reserva.md)).

**Cuando nadie responde.** Un job busca cada 30 s las órdenes que llevan 2 minutos en `PENDING` o
`INVENTORY_RESERVED` y publica `order.timed_out.v1`. Inventory libera el stock, o deja una lápida si
la reserva todavía no ha ocurrido. Payment deja siempre su propia lápida, para que un cobro tardío
nunca llegue al gateway, y reembolsa el cobro que ya se hizo (`payment.refunded.v1`). El cobro y el
timeout se serializan con un cerrojo consultivo (advisory lock) de Postgres por orden
([ADR-016](docs/adr/ADR-016-timeout-de-saga-con-job-shedlock-y-order-timed-out.md),
[ADR-017](docs/adr/ADR-017-reembolso-y-lapida-de-pago-serializados-por-cerrojo-consultivo.md)).

## Garantías

| Garantía | Qué significa aquí | Lo demuestra |
|---|---|---|
| **Ningún evento se pierde** (publicación at-least-once) | Una orden y su evento comitean en la misma transacción. El evento llega al broker después del commit, aunque el broker estuviera caído en ese momento. Una fila se marca como publicada solo cuando el broker la confirma. | `OutboxAtomicityIT`, `BrokerRestartChaosIT`, `PostgresOutageChaosIT` |
| **Un solo efecto de negocio por mensaje** | Los duplicados llegan, y se absorben: la marca en `processed_message` y el efecto comitean juntos. Los respalda una restricción sobre la clave de negocio (`UNIQUE (order_id)` en reservas y pagos). | `DuplicateDeliveryIT`, `ConsumerCrashChaosIT`, `DuplicateMessageChaosIT` |
| **Una sola orden por `Idempotency-Key`** | La misma clave con el mismo cuerpo devuelve la misma respuesta. La misma clave con otro cuerpo devuelve `422`. | [`IdempotencyKeyIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/web/IdempotencyKeyIT.java) |
| **Los fallos se clasifican, nunca entran en bucle** | Los errores transitorios suben 4 escalones de retry (5 s, 30 s, 2 min, 10 min) y después van a la DLQ. Los permanentes (JSON malformado, un tipo ausente o inesperado, una validación fallida) van a la DLQ en el primer intento, con la causa raíz en sus headers. La cola de la saga se enlaza con comodines, así que confirma y descarta los tipos de evento que no conoce. | `RetryAndDlqIT`, [`RetryTierIT`](libs/common-messaging/src/test/java/com/orderflow/messaging/retry/RetryTierIT.java), [`PoisonMessageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/PoisonMessageChaosIT.java) |
| **Tolerancia al desorden** | Un evento que llega antes que su predecesor se reintenta. Uno que llega cuando la orden ya avanzó se registra como ignorado y se confirma ([ADR-011](docs/adr/ADR-011-eventos-adelantados-y-tardios-en-la-saga.md)). | [`OrderTimelineIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/OrderTimelineIT.java), `SagaTransitionTest` |
| **Consistencia eventual acotada** | Toda orden termina en `CONFIRMED`, o en `CANCELLED` con un motivo, salvo que un mensaje que necesita esté en la DLQ (ver más abajo). El camino feliz se cierra en medio segundo, más o menos. Una orden parada 2 minutos vence y se compensa. | `CompensationIT`, [`SagaTimeoutIT`](services/order-service/src/test/java/com/orderflow/order/infrastructure/SagaTimeoutIT.java), [`StalledSagaChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/StalledSagaChaosIT.java) |
| **Una orden cancelada no se queda cobrada** | Una orden vencida se reembolsa, o se rechaza su cobro tardío, según quién gane el cerrojo. | [`RefundOnTimeoutIT`](services/payment-service/src/test/java/com/orderflow/payment/infrastructure/RefundOnTimeoutIT.java), `StalledSagaChaosIT` |

### Lo que no garantiza

- **Entrega exactly-once.** Ningún sistema de extremo a extremo la tiene. OrderFlow entrega al menos
  una vez y hace que el efecto sea idempotente. Si se pierde un publisher confirm, el evento se
  publica otra vez, a propósito ([ADR-002](docs/adr/ADR-002-outbox-transaccional-y-skip-locked.md),
  [ADR-003](docs/adr/ADR-003-estrategia-de-idempotencia.md)).
  [ADR-006](docs/adr/ADR-006-al-menos-una-vez-con-efecto-idempotente.md) enumera las cinco formas en
  que un mensaje se repite aquí, y qué tests las provocan.
- **Orden.** Ni global ni por orden de compra. `SKIP LOCKED`, el backoff y los escalones de retry
  reordenan los eventos, y los consumidores están escritos para tolerarlo.
- **Emails exactly-once.** Un email no puede comitear junto con una fila de la base de datos. Si el
  proceso muere entre el `250 OK` del SMTP y el commit, el cliente recibe el email dos veces
  ([ADR-022](docs/adr/ADR-022-email-at-least-once-dentro-de-la-transaccion-del-consumidor.md)).
- **Avance con el broker caído.** Los eventos esperan en el outbox lo que dure la caída. Si es larga,
  el timeout de la saga cancela órdenes, y su compensación corre cuando vuelve el broker.
- **Recuperación automática desde la DLQ.** Los mensajes muertos esperan a que una persona los
  reinyecte (`POST /api/v1/admin/dlq/{queue}/replay`). Una compensación atascada en la DLQ deja su
  orden en `COMPENSATING` hasta entonces, porque el timeout no vigila ese estado.
- **Alta disponibilidad.** Hay una réplica de cada servicio, un nodo de RabbitMQ con colas clásicas
  durables y una instancia de Postgres para las cuatro bases. Sobrevive a reinicios y a contenedores
  recreados, no a la pérdida del disco de un nodo.

### La trampa clásica de RabbitMQ

`default-requeue-rejected: true` más una excepción que nunca desaparece es un bucle infinito a
máxima velocidad: el broker devuelve el mensaje, el consumidor vuelve a fallar, para siempre, y la
cola que hay detrás deja de avanzar. Spring AMQP reencola por defecto los mensajes rechazados.
OrderFlow confirma a mano, nunca reencola y pasa todos los fallos por el clasificador. Esa regla no
es solo configuración:
[`ListenerInvariantsVerifier`](libs/common-messaging/src/main/java/com/orderflow/messaging/listener/ListenerInvariantsVerifier.java)
se niega a arrancar un servicio cuyo modo de ack no sea `manual` o cuyo requeue no sea `false`, y
dejarlos sin declarar también cuenta como violación.

## Cómo funciona

**Outbox transaccional** ([ADR-002](docs/adr/ADR-002-outbox-transaccional-y-skip-locked.md)).
El caso de uso escribe el agregado y una fila de `outbox_event` en una sola transacción. Un
publicador consulta cada 200 ms con `SELECT … FOR UPDATE SKIP LOCKED LIMIT 100`, así que varias
instancias nunca toman las mismas filas. Publica cada evento como `PERSISTENT` y espera el publisher
confirm en el mismo canal que usó. Solo entonces marca la fila. Un fallo deja la fila pendiente con
backoff exponencial. Se descartó CDC con Debezium: añadiría Kafka Connect solo para enseñar el mismo
patrón.

**Consumidor idempotente** ([ADR-003](docs/adr/ADR-003-estrategia-de-idempotencia.md)). Todo
listener llama a `IdempotentHandler`, que ejecuta
`INSERT INTO processed_message … ON CONFLICT DO NOTHING` y el efecto en la misma transacción.
Cuando dos entregas compiten, Postgres bloquea el segundo insert sobre la fila sin comitear del
primero, y después no inserta nada. La clave es `(consumer_name, message_id)`, porque un evento lo
consumen varios servicios y cada uno debe procesarlo una vez.

**Reintentos y DLQ** ([ADR-005](docs/adr/ADR-005-un-escalon-de-retry-es-una-cola.md),
[ADR-010](docs/adr/ADR-010-clasificacion-de-errores.md),
[ADR-012](docs/adr/ADR-012-copia-a-la-dlq-con-headers-de-diagnostico.md)). Cada escalón de retry es
su propia cola con un TTL fijo. Una sola cola con TTL por mensaje bloquearía un reintento de
5 segundos detrás de uno de 10 minutos, porque RabbitMQ solo expira los mensajes en la cabeza de la
cola. El mensaje original se confirma únicamente cuando el broker confirma que la copia está en el
siguiente escalón, o en la DLQ. La copia de la DLQ lleva `x-death-reason`, la clase y el mensaje de
la causa raíz, un stack trace recortado y el enrutamiento original. Las DLQ no tienen consumidor, así
que se acumulan donde las métricas y la alerta pueden verlas. La inspección y el replay pasan por
`order-service` ([ADR-013](docs/adr/ADR-013-replay-de-la-dlq-a-su-cola-de-trabajo.md)).

**Circuit breaker** ([ADR-014](docs/adr/ADR-014-circuit-breaker-del-gateway-de-pago.md)).
Resilience4j envuelve el gateway de pago. Solo cuentan como fallo las señales de un gateway enfermo:
una tarjeta rechazada es una respuesta sana. Con el circuito abierto, el pago pasa al siguiente
escalón de retry en vez de martillear el gateway.

**Saga** ([ADR-004](docs/adr/ADR-004-coreografia-con-agregador-de-estado.md),
[ADR-011](docs/adr/ADR-011-eventos-adelantados-y-tardios-en-la-saga.md)). Cada evento es una
transición con un estado de origen y uno de destino, validada en el dominio en Java puro. El ADR
registra lo que costó la coreografía (contexto copiado en los eventos, eventos adelantados, una
compensación por timeout repartida entre tres servicios) y cuándo pasar a un orquestador.

**Continuidad de la traza** ([ADR-019](docs/adr/ADR-019-traza-en-headers-amqp-con-micrometer-tracing.md),
[ADR-020](docs/adr/ADR-020-contexto-de-traza-guardado-en-el-outbox-y-restaurado-al-publicar.md)).
El outbox rompe las trazas: el publicador es un job posterior en otro hilo. Por eso, al escribir la
fila del outbox se guarda en ella el `traceparent` activo, y el publicador lo restaura como padre de
un span `outbox publish` que cubre el envío y el confirm. Sin eso, una orden son cinco trazas
desconectadas. Con eso, es la de la captura de arriba.

## Cómo lo rompí

### A propósito: el consumidor ingenuo

La rama
[`how-i-broke-it/naive-consumer`](https://github.com/Joan-Acevedo/Orderflow/tree/how-i-broke-it/naive-consumer)
contiene un solo commit que nunca se mergea:
[`669634f`](https://github.com/Joan-Acevedo/Orderflow/commit/669634f505288d4b1a9004aceb29d20f215aa8db).
Sustituye el handler idempotente por lo que suele ser una primera versión:

```java
if (store.isProcessed(consumerName, messageId)) {   // 1. comprobar
    return false;
}
effect.run();                                       // 2. actuar, en la transacción del caso de uso
store.tryMark(consumerName, messageId);             // 3. marcar, en otra distinta
```

También quita la segunda línea de defensa: la comprobación «¿esta orden ya tiene una reserva?» y la
restricción `UNIQUE (order_id)`. Con ellas en su sitio, la restricción habría parado este duplicado
en concreto. Sin ellas, nada lo para. Cada uno de los tres pasos parece razonable por separado.
`DuplicateDeliveryIT`, sin tocar, falló en las 4 ejecuciones:

```
DuplicateDeliveryIT > mismoMessageId_entregado50VecesEnParalelo_produceUnSoloEfectoY49Duplicados() FAILED
    org.opentest4j.AssertionFailedError: [una sola entrega produce efecto]
    expected: 1.0
     but was: 2.0
```

El listener arranca con dos consumidores. Los dos leen «no procesado» antes de que ninguno haya
escrito su marca, así que la misma orden reserva su stock dos veces.

En `main`, la marca y el efecto comitean en una sola transacción con
`INSERT … ON CONFLICT DO NOTHING`. El insert de la segunda entrega se bloquea sobre la fila sin
comitear de la primera, y después no inserta nada. La carrera la resuelve Postgres, no Java.

### Sin querer: bugs encontrados por el camino

| Qué se rompió | Cómo se encontró | Arreglo |
|---|---|---|
| **El outbox marcaba como publicado un evento perdido.** Si el canal se cerraba entre el envío y la espera del confirm, el proxy de canales de Spring abría uno nuevo sin avisar. Un canal sin nada pendiente lo «confirma» todo, así que la fila quedaba marcada y el evento había desaparecido. | Un fallo intermitente de `OutboxPublisherIT` en CI | [`d61f6bd`](https://github.com/Joan-Acevedo/Orderflow/commit/d61f6bd9b5211012e8292df85916ad448289c204): esperar el confirm en el canal real por el que salió el mensaje |
| **Clientes cobrados por órdenes que nunca se confirmaban.** Desde que hubo reintentos, `payment.succeeded` podía llegar mientras `inventory.reserved` esperaba en un escalón de retry. La saga lo ignoraba como transición inválida, y la orden se quedaba en `INVENTORY_RESERVED`. | Al revisar la saga cuando entraron los escalones de retry | [`69a30fb`](https://github.com/Joan-Acevedo/Orderflow/commit/69a30fb82d7795df53ded0d77aff41a92fbcd414): un evento es una transición con un estado de origen. Los adelantados se reintentan y los tardíos se ignoran |
| **Una orden vencida todavía se podía cobrar.** payment-service podía procesar una reserva encolada después de que el timeout cancelara la orden. | Anotado como límite conocido en ADR-016 al entregar el timeout | [`153d92a`](https://github.com/Joan-Acevedo/Orderflow/commit/153d92a27ddc055ef72e1a5a01f12f34f4b48dcf): reembolso o lápida, serializados con el cobro por un cerrojo consultivo |
| **La prueba de carga pasaba mientras la saga se quedaba atrás.** Con payment-service procesando 0,67 órdenes/s frente a 1/s de llegada, k6 salía con 0, porque ninguna orden esperaba lo suficiente para vencer. | Al revisar la rama de k6 | [`d2e33c5`](https://github.com/Joan-Acevedo/Orderflow/commit/d2e33c5a3f4b644d4545bd984238947eeff81ef9): la ejecución falla si la saga no se cierra en los 30 s siguientes al último `POST` |
| **El contador de órdenes habría desaparecido del dashboard.** `_created` es un sufijo reservado de OpenMetrics, y el cliente de Prometheus lo elimina. | `MetricsContractIT`, en su primera ejecución | [`9353abc`](https://github.com/Joan-Acevedo/Orderflow/commit/9353abc7c0dd5d82cde4bd069c297d6fc4fabfa2): el contador se llama `orderflow.orders` |

## Evidencia

### Carga: 500 órdenes por minuto

[`tools/k6/create-orders.js`](tools/k6/create-orders.js) ejecuta k6 en modelo abierto: 1 minuto de
subida y después 10 minutos a 500 órdenes/min, con una de cada 20 órdenes rechazada para que pase por
la compensación. La ejecución falla si el p95 del `POST` llega a 200 ms, si falla más del 1 % de las
peticiones, si k6 no puede lanzar una orden a tiempo o si la saga no ha cerrado todas las órdenes en
los 30 s siguientes al último `POST`
([ADR-023](docs/adr/ADR-023-carga-en-modelo-abierto-con-k6-y-la-saga-al-dia-como-umbral.md)).
Ese último umbral se añadió en la revisión, después de las dos ejecuciones de abajo. Su script medía
lo mismo, pero sin fallar por ello.

| | Trazas al 100 % | Sin trazas | Umbral |
|---|---|---|---|
| `POST` p50 / p95 / p99 | 9,9 / **12,7** / 16,4 ms | 9,8 / **12,6** / 15,8 ms | p95 < 200 ms |
| `POST` fallidos en la fase sostenida | 0 de 5000 | 0 de 5001 | < 1 % |
| Órdenes creadas / confirmadas / canceladas (`CARD_DECLINED`) | 5249 / 4986 / 263 | 5250 / 4986 / 264 | — |
| Saga cerrada tras el último `POST` | ≤ 6 s | ≤ 3 s | < 30 s |
| Vencidas / sin stock / en la DLQ | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 |
| Saga confirmada: media / p95 | 0,465 / 0,63 s | 0,400 / 0,55 s | — |
| Retraso máximo del outbox | 0,28 s | 0,25 s | — |

Las trazas al 100 % no mueven el `POST`, pero suman unos 65 ms a la saga. Estos números son de una
sola máquina (Ryzen 5 9600X, Docker Desktop en Windows) con los servicios como jars en el host. Una
ejecución posterior contra los contenedores dio un p95 del `POST` de 5,8 ms, porque k6 ya no pasa por
la redirección de puertos de Docker Desktop. El informe completo, con las ejecuciones que se hicieron
fallar a propósito, está en [`docs/carga-k6.md`](docs/carga-k6.md).

![Dashboard de Grafana durante una ejecución de k6 a 500 órdenes/min](docs/img/grafana-dashboard.png)

*El dashboard de Grafana versionado durante una ejecución de k6 contra los contenedores el
2026-12-23. En esa ejecución k6 midió 5251 órdenes, 264 de ellas rechazadas y compensadas, un p95 del
`POST` de 7,7 ms, y la saga se cerró 5 s después del último `POST`. Las colas de trabajo siguen
vacías, nada se reintenta y el circuit breaker sigue cerrado. A la izquierda, el pico de 22 s en la
duración de la saga es la orden de la demo con el broker parado, de un minuto antes. Las DLQ de pago
y de la saga guardan 17 mensajes envenenados cada una, de ejecuciones anteriores de `demo.sh`. Eso
supera el umbral de 10 (la línea roja), así que `DeadLetterQueueBacklog` salta para las dos. Ninguno
viene de la prueba de carga.*

### La demo

[`tools/demo/demo.sh`](tools/demo/demo.sh) levanta la pila desde las imágenes reales y ejecuta cuatro
flujos en unos 21 s. Cada flujo tiene un plazo y comprueba su resultado. Sale con 1 si un flujo no
llega a él, y con 2 si la pila no arranca.

| Flujo | Qué comprueba | Última ejecución |
|---|---|---|
| Camino feliz | `CONFIRMED`; el mismo `POST` con la misma `Idempotency-Key` devuelve la misma orden; 2 emails en Mailpit; un enlace a la traza | `CONFIRMED` en 1153 ms |
| Tarjeta rechazada (`19.13`) | `CANCELLED` con `payment.failed.v1`, `inventory.released.v1` y `CARD_DECLINED` en la línea de tiempo; el stock vuelve al valor que tenía antes de la orden | `CANCELLED` en 1162 ms |
| Mensaje envenenado | un `inventory.reserved.v1` truncado llega a las dos DLQ en el primer intento, con `deathReason=permanent`, `x-retry-count=0` y la causa raíz de Jackson | las dos DLQ, sin reintentos |
| Broker parado | con RabbitMQ parado, el `POST` devuelve `201` y el evento espera en `outbox_event`; cuando vuelve el broker, la orden se confirma sin que nadie toque nada | `CONFIRMED` 6,1 s después de volver el broker |

### Suite de caos

Las clases `*ChaosIT` de [`e2e-tests`](e2e-tests/src/test/java/com/orderflow/e2e/) ejecutan los
cuatro servicios contra contenedores reales de Postgres y RabbitMQ, **con la configuración de
producción**: el backoff real del outbox, los escalones de retry reales y el job de timeout real. CI
las ejecuta en su propio job en cada pull request
([ADR-018](docs/adr/ADR-018-suite-de-caos-sobre-la-pila-e2e.md)).

| Escenario | Test | Cómo lo rompe | Qué debe cumplirse |
|---|---|---|---|
| Broker caído a mitad de flujo | [`BrokerRestartChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/BrokerRestartChaosIT.java) | `docker stop` de RabbitMQ con 5 órdenes en vuelo, y 5 más creadas mientras está caído | las 10 llegan a `CONFIRMED`, con un solo efecto en cada servicio |
| El consumidor muere entre el commit y el ack | [`ConsumerCrashChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/ConsumerCrashChaosIT.java) | payment cobra y comitea, y después su canal se cierra en vez de confirmar | la reentrega se detecta como duplicado: un solo cobro |
| Postgres caído | [`PostgresOutageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/PostgresOutageChaosIT.java) | `docker stop` de Postgres mientras se publica, y mientras se consume | los eventos pendientes salen cuando vuelve; los consumidores fallan como transitorios y cobran una vez; todas las órdenes llegan a `CONFIRMED` |
| Duplicado a propósito | [`DuplicateMessageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/DuplicateMessageChaosIT.java) | el `inventory.reserved.v1` real del outbox, publicado 20 veces | 20 duplicados contados en payment y en la saga, un solo cobro |
| Mensaje envenenado | [`PoisonMessageChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/PoisonMessageChaosIT.java) | JSON truncado con un tipo válido | las dos DLQ en el primer intento, sin reintentos, y la siguiente orden pasa |
| Saga atascada | [`StalledSagaChaosIT`](e2e-tests/src/test/java/com/orderflow/e2e/StalledSagaChaosIT.java) | se apaga payment-service, y con SQL se atrasa 3 minutos la última transición de la orden | el job de timeout real la cancela, y cuando payment vuelve no queda ningún cobro sin reembolsar |

## Cómo ejecutarlo

Hace falta Docker con Compose v2. Java 21 solo se necesita para ejecutar los tests: las imágenes
compilan dentro de Docker
([ADR-024](docs/adr/ADR-024-imagenes-con-dockerfile-multi-etapa-y-demo-contra-el-compose.md)).

```bash
docker compose -f infra/docker-compose.yml up -d --build --wait   # primera compilación: unos 2 min
tools/demo/demo.sh                                                 # los cuatro flujos (bash; Git Bash en Windows)
```

| | |
|---|---|
| Front de prueba: comprar, seguir la orden con su stock y sus emails, y provocar duplicados, un mensaje envenenado, un circuito abierto y un replay de la DLQ | <http://localhost:8180> |
| API de order-service | <http://localhost:8181> |
| Jaeger | <http://localhost:16686> |
| Grafana (el dashboard es la página de inicio, solo lectura sin usuario) | <http://localhost:3000> |
| Prometheus, con la alerta de la DLQ | <http://localhost:9090/alerts> |
| Administración de RabbitMQ (`orderflow` / `orderflow-local`) | <http://localhost:15672> |
| Mailpit | <http://localhost:8025> |

Crear una orden a mano y leer su línea de tiempo:

```bash
curl -s -X POST http://localhost:8181/api/v1/orders \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: mi-primera-orden' \
  -d '{"customerId":"c0ffee00-0000-4000-8000-000000000001","currency":"EUR",
       "lines":[{"sku":"SKU-001","qty":1,"unitPrice":25.00}]}'

curl -s http://localhost:8181/api/v1/orders/<id>/events
```

O explorar la API con la colección de [Bruno](https://www.usebruno.com/) de
[`tools/bruno/`](tools/bruno/): abre la carpeta en Bruno y elige el entorno `local`. Recorre el camino
feliz con su idempotencia, los tres finales fallidos (dos de ellos compensados), los errores de la
API, la administración de la DLQ y el actuator. Las peticiones que esperan a la saga consultan la
orden antes de enviarse, así que lo que ves es el resultado final. Cada petición comprueba lo que
muestra, y la colección entera se ejecuta desde la terminal
([ADR-025](docs/adr/ADR-025-coleccion-de-bruno-en-yaml-que-espera-a-la-saga.md)):

```bash
cd tools/bruno && npx --yes @usebruno/cli@4.4.0 run -r --env local --exclude-tags modifica-broker
```

Eso ejecuta 23 peticiones en unos 5 s. El tag deja fuera la única petición que modifica el broker: un
replay de la DLQ.

El simulador de pago decide por el importe, así que todos los resultados se pueden reproducir: `.13`
es una tarjeta rechazada, `.77` es saldo insuficiente, y `.99` y los importes de más de 5000 ejercitan
los escalones de retry y el circuit breaker
([reglas](services/payment-service/src/main/resources/application.yml)).

Tests y carga:

```bash
./gradlew build            # tests unitarios y de integración; Testcontainers necesita Docker arrancado
./gradlew chaosTest        # la suite de caos: lenta, corre con los tiempos de producción
tools/k6/run.sh mi-prueba  # 500 órdenes/min durante 10 min contra la pila de compose
```

CI ejecuta `lint`, `build-test` y `chaos` en cada pull request. No hay H2 en ninguna parte: todo test
que toca SQL corre contra Postgres 17 en un contenedor, y el build se niega a resolver una base de
datos embebida.

## Estructura del repositorio

```
libs/
  common-events/      sobre CloudEvents, records de evento, ids ULID. Sin Spring web ni JPA
  common-messaging/   outbox, IdempotentHandler, topología, clasificador, retry/DLQ, trazas
  common-testing/     clase base de Testcontainers, fixtures, helpers de Awaitility, reglas de ArchUnit
services/
  order-service/      domain/ (Java puro) → application/ (casos de uso) → infrastructure/
  inventory-service/
  payment-service/
  notification-service/
e2e-tests/            los cuatro servicios en una JVM, el camino feliz y la suite de caos
contracts/            JSON Schema de cada evento, versionado en el tipo (order.created.v1)
web/                  front de prueba: ficheros estáticos y el proxy nginx delante de la API
infra/                compose, inicialización de Postgres, reglas de Prometheus, dashboards de Grafana
tools/                demo.sh, colección de Bruno, k6, hooks de git
docs/                 ADRs, plan, informe de carga
```

## Decisiones

Toda elección que tenía una alternativa real tiene un ADR en [`docs/adr/`](docs/adr/). La tabla
resume cada decisión.

| ADR | Decisión |
|---|---|
| [000](docs/adr/ADR-000-version-de-spring-boot-y-gradle.md) | Spring Boot 3.5 y Gradle 8.14 en vez de Boot 4: cero fricción con el ecosistema |
| [001](docs/adr/ADR-001-rabbitmq-como-broker.md) | RabbitMQ en vez de Kafka |
| [002](docs/adr/ADR-002-outbox-transaccional-y-skip-locked.md) | Outbox transaccional que se vacía con `FOR UPDATE SKIP LOCKED` |
| [003](docs/adr/ADR-003-estrategia-de-idempotencia.md) | Deduplicar por `(consumer_name, message_id)` en la transacción del efecto |
| [004](docs/adr/ADR-004-coreografia-con-agregador-de-estado.md) | Coreografía, con `order-service` observando en vez de dirigir |
| [005](docs/adr/ADR-005-un-escalon-de-retry-es-una-cola.md) | Una cola por escalón de retry, con un TTL fijo |
| [006](docs/adr/ADR-006-al-menos-una-vez-con-efecto-idempotente.md) | At-least-once en cada salto, un efecto idempotente, y ninguna promesa de exactly-once ni de orden |
| [007](docs/adr/ADR-007-una-base-de-datos-por-servicio.md) | Una base de datos por servicio, en una sola instancia de Postgres |
| [008](docs/adr/ADR-008-version-en-el-type-y-gemelos-con-el-mismo-id.md) | La versión vive en el `type`; solo los cambios que rompen al lector reciben un `.v2`, cuyo gemelo comparte el `id` |
| [009](docs/adr/ADR-009-contexto-de-saga-en-los-eventos.md) | Cada evento de la saga lleva el contexto que necesita el paso siguiente |
| [010](docs/adr/ADR-010-clasificacion-de-errores.md) | Un solo clasificador decide qué se reintenta; ante la duda, es transitorio |
| [011](docs/adr/ADR-011-eventos-adelantados-y-tardios-en-la-saga.md) | Los eventos adelantados se reintentan, los tardíos se ignoran |
| [012](docs/adr/ADR-012-copia-a-la-dlq-con-headers-de-diagnostico.md) | La DLQ recibe una copia confirmada con headers de diagnóstico |
| [013](docs/adr/ADR-013-replay-de-la-dlq-a-su-cola-de-trabajo.md) | El replay devuelve un mensaje solo a la cola que falló |
| [014](docs/adr/ADR-014-circuit-breaker-del-gateway-de-pago.md) | El circuit breaker solo cuenta como fallo un gateway enfermo |
| [015](docs/adr/ADR-015-compensacion-de-stock-idempotente-por-estado-de-la-reserva.md) | La liberación de stock es idempotente gracias al estado de la reserva |
| [016](docs/adr/ADR-016-timeout-de-saga-con-job-shedlock-y-order-timed-out.md) | Un job con ShedLock vence las sagas atascadas con `order.timed_out.v1` |
| [017](docs/adr/ADR-017-reembolso-y-lapida-de-pago-serializados-por-cerrojo-consultivo.md) | Reembolso o lápida, serializados con el cobro por un cerrojo consultivo |
| [018](docs/adr/ADR-018-suite-de-caos-sobre-la-pila-e2e.md) | La suite de caos rompe la pila e2e con la configuración de producción |
| [019](docs/adr/ADR-019-traza-en-headers-amqp-con-micrometer-tracing.md) | La traza cruza el broker en el header AMQP `traceparent` |
| [020](docs/adr/ADR-020-contexto-de-traza-guardado-en-el-outbox-y-restaurado-al-publicar.md) | El outbox guarda el contexto de traza y el publicador lo restaura |
| [021](docs/adr/ADR-021-metricas-por-scrape-de-prometheus-y-alerta-de-dlq-como-regla-probada.md) | Scrape de Prometheus, y una alerta de DLQ probada con `promtool` |
| [022](docs/adr/ADR-022-email-at-least-once-dentro-de-la-transaccion-del-consumidor.md) | Los emails son at-least-once, enviados dentro de la transacción del consumidor |
| [023](docs/adr/ADR-023-carga-en-modelo-abierto-con-k6-y-la-saga-al-dia-como-umbral.md) | Carga en modelo abierto, que solo se da por sostenida si la saga va al día |
| [024](docs/adr/ADR-024-imagenes-con-dockerfile-multi-etapa-y-demo-contra-el-compose.md) | Un Dockerfile multi-etapa, y la demo corre contra esas imágenes |
| [025](docs/adr/ADR-025-coleccion-de-bruno-en-yaml-que-espera-a-la-saga.md) | La colección de la API es Bruno en YAML, y espera a la saga antes de comprobar |
| [026](docs/adr/ADR-026-domain-vigilado-con-archunit-y-bases-embebidas-rechazadas-por-gradle.md) | Una lista de permitidos de ArchUnit mantiene `domain/` en el JDK, y Gradle rechaza las bases embebidas |
| [027](docs/adr/ADR-027-front-de-prueba-estatico-tras-nginx-y-stock-de-solo-lectura.md) | Un front de prueba mínimo: ficheros estáticos tras un proxy nginx, más un endpoint de stock de solo lectura |

## Desarrollo asistido por IA

Este repositorio se construyó con Claude Code, y su configuración está commiteada como parte del
proyecto. [`CLAUDE.md`](CLAUDE.md) enumera diez invariantes: no publicar dentro de una transacción de
negocio, todo listener por `IdempotentHandler`, ack manual, dinero en `BigDecimal`, etc. Violar una
es un bug, no una cuestión de estilo. Los hooks de [`.claude/hooks/`](.claude/hooks/) comprueban
parte de ellas de forma mecánica, y el resto queda para la revisión y los tests:

- `check-invariants` relee cada fichero Java o YAML justo después de editarlo y devuelve los casos de
  auto-ack, requeue, H2, `double` para dinero, `LocalDateTime`, imports de Spring en `domain/` y
  `rabbitTemplate.send` directo fuera de la librería de mensajería.
- `guard-files` bloquea las ediciones a una migración Flyway existente y exige la nomenclatura de
  Flyway.
- `guard-bash` bloquea los force push, `git commit --no-verify` y los push que nombran `main`. Un hook
  `pre-push` de git en [`tools/git-hooks/`](tools/git-hooks/) rechaza cualquier push a `main` una vez
  que `core.hooksPath` apunta a él, con `ALLOW_MAIN_PUSH=1` como salida explícita.
- `verify-build` formatea y compila el código principal al terminar un turno, y devuelve el error si
  el build se rompe.

Los hooks solo ven lo que edita el agente, así que el build también comprueba dos de las invariantes
([ADR-026](docs/adr/ADR-026-domain-vigilado-con-archunit-y-bases-embebidas-rechazadas-por-gradle.md)):

- **`domain/` depende solo del JDK y de sí mismo.** Lo exige una regla de ArchUnit en el
  `ArquitecturaTest` de cada servicio. Es una lista de permitidos, así que también detecta el contrato
  de eventos o una dependencia de `application/`.
- **Ninguna base de datos embebida.** El plugin de convención rechaza H2, HSQLDB y Derby. Si una llega
  a cualquier classpath, de forma directa o transitiva, Gradle se niega a resolverla.

Los [subagentes](.claude/agents/) cubren los trabajos recurrentes: ejecutar y arreglar la suite de
Testcontainers, depurar mensajes atascados, revisar un diff contra las invariantes, escribir ADRs y
migraciones Flyway. Lo importante no es que una IA haya escrito código. Las reglas que hacen correcto
al sistema están escritas donde una herramienta puede hacerlas cumplir.

## Limitaciones conocidas y próximos pasos

- Un umbral de cobertura y el escaneo de secretos en CI quedan fuera de alcance. JaCoCo escribe sus
  informes en cada build, pero nada falla por ellos, y no hay job de `gitleaks`.
- `processed_message` crece para siempre: `purgeOlderThan` existe y está probado, pero nada lo
  programa.
- Con el broker parado dentro de la red de compose, la conexión no se rechaza. El publicador del
  outbox espera hasta 60 s, el timeout de conexión por defecto del cliente, antes de poder
  reintentar. No se pierde ningún evento, pero configurar `spring.rabbitmq.connection-timeout` sigue
  pendiente.
- La suite de caos para contenedores y cierra contextos de Spring. Sigue pendiente un `docker kill`
  de un contenedor de servicio, ahora que existen las imágenes, y también un smoke test de las
  imágenes en CI.
- Nada en el build comprueba que un listener pase por `IdempotentHandler` (invariante 2). El simulador
  de pago no deduplica un cobro repetido por `orderId`, como haría un proveedor real
  ([ADR-006](docs/adr/ADR-006-al-menos-una-vez-con-efecto-idempotente.md)).
- Próximas evoluciones: colas quórum, Spring Boot 4 (ADR-000) y un check de CI que compare cada
  esquema publicado con el de `main`
  ([ADR-008](docs/adr/ADR-008-version-en-el-type-y-gemelos-con-el-mismo-id.md)).

## Stack

Java 21 · Spring Boot 3.5 · Spring AMQP · RabbitMQ 4.3 · PostgreSQL 17 · Flyway · Resilience4j ·
ShedLock · Micrometer Tracing (OpenTelemetry) → Jaeger · Prometheus · Grafana · Mailpit · k6 ·
JUnit 5 · Testcontainers · Awaitility · Gradle (Kotlin DSL) · GitHub Actions
