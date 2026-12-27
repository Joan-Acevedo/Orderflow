# OrderFlow — Plan de desarrollo detallado

> Documento de trabajo (español). El README de `main` va en **español**; la versión en inglés vive en la rama `english`.
> Proyecto 2 de 3 del portafolio. Duración objetivo: **5 semanas · ~67 h** (13–15 h/semana).

---

## 0. La tesis del proyecto

**Frase gancho (la del README, aquí en inglés):**
> *"Event-driven order processing where no message is lost, none is processed twice, and failures recover on their own — proven by chaos tests that run in CI."*

**El problema de ingeniería que resuelve** (esto es lo que abre el README, no la lista de tecnologías):

Cuando partes un monolito en servicios que se comunican por mensajes, aparecen cuatro problemas que no existían antes:

| # | Problema | Mecanismo que lo resuelve | Se demuestra con |
|---|---|---|---|
| 1 | La orden se guarda pero el evento nunca se publica (o al revés) | **Outbox transaccional** | Test de caos: matar el proceso tras el commit → el evento sale al reiniciar |
| 2 | El broker reentrega el mismo mensaje y el efecto se duplica | **Idempotencia con `processed_message`** | 50 entregas del mismo mensaje → 1 solo efecto |
| 3 | Una dependencia falla y el mensaje se pierde o bloquea la cola | **Retry con backoff + DLQ + circuit breaker** | Simulador de pagos con fallos inyectables |
| 4 | Un paso intermedio falla y el sistema queda inconsistente | **Saga por coreografía + compensación + timeout** | `PaymentFailed` → stock liberado → orden cancelada |

Esos cuatro mecanismos **son** el proyecto. Todo lo demás (el CRUD de órdenes, el inventario) es andamiaje para poder demostrarlos.

**Lo que NO es este proyecto:** un e-commerce. No hay carrito, catálogo, cupones ni checkout. El dominio se mantiene deliberadamente pobre para que el lector vea la infraestructura de mensajería, que es lo valioso.

---

## 1. Stack y versiones

| Capa | Elección | Versión (verificada 2026-08-21) |
|---|---|---|
| Lenguaje | Java | **21 LTS** (Temurin, ya instalado) |
| Framework | Spring Boot | **3.5.16** — fijado, ver §1.1 |
| Build | Gradle Kotlin DSL, multi-módulo, version catalog | wrapper **8.14.5** — ver §1.1 |
| Broker | RabbitMQ | `4.3-management-alpine` (con `rabbitmq_prometheus`) |
| BD | PostgreSQL | `17-alpine` (una instancia, una BD por servicio — ADR-007) |
| Migraciones | Flyway | la que traiga el BOM |
| Mensajería | Spring AMQP (`spring-boot-starter-amqp`) | — |
| Resiliencia | Resilience4j (circuit breaker, retry) | starter compatible con la línea de Boot elegida |
| Tests | JUnit 5 + Testcontainers + AssertJ + Awaitility | Testcontainers **2.0.5** |
| Contratos | CloudEvents 1.0 (sobre propio, sin SDK) + JSON Schema (`networknt/json-schema-validator`) | — |
| Observabilidad | Micrometer + Micrometer Tracing (bridge OTel) → **Jaeger** (OTLP) + **Prometheus** + **Grafana** | Jaeger `all-in-one` |
| Carga | k6 (contenedor, no instalación local) | — |
| Calidad | Spotless (palantir-java-format) + JaCoCo + ArchUnit | — |
| CI | GitHub Actions | — |
| Secretos | Gitleaks en CI *(fuera de alcance, §9)* | — |

### 1.1 Decisión tomada: Spring Boot 3.5.16 y Gradle 8.14.5

**Spring Boot 3.5.16**, descartando 4.1.1:

- **3.5.16** → ecosistema 100 % compatible (Resilience4j, Testcontainers, springdoc, ejemplos y respuestas en internet). Cero fricción. Es lo que usa la mayoría del mercado freelance hoy.
- **4.1.1** → se ve más moderno en el README, pero Spring Framework 7 cambia APIs, algunas librerías de terceros van detrás y **cada incompatibilidad que depures sale de tus 67 h**.

Queda `ADR-000` con la decisión y la migración a Boot 4 como ítem de *roadmap*. Saber justificar por qué no usaste lo último también es criterio.

**Gradle 8.14.5, no 9.7.1** (que es el actual). Consecuencia directa de la decisión anterior: la documentación del plugin de Gradle de Spring Boot 3.5 dice literalmente *"requires Gradle 7.x (7.6.4 or later) or 8.x (8.4 or later)"*. Gradle 9 no está soportado por esta línea de Boot. Va al mismo ADR-000.

El wrapper se instaló verificando el SHA-256 del `gradle-wrapper.jar` contra el publicado por Gradle, y `gradle-wrapper.properties` fija `distributionSha256Sum` para que cualquier clon valide la distribución antes de ejecutarla.

### 1.2 Precondiciones de entorno

- [x] Java 21 (`java -version` → 21.0.11 Temurin)
- [x] Docker 29 + Compose v5 instalados
- [x] **Docker Desktop arrancado** y verificado con `docker run --rm hello-world` (tarea 0.1)
- [ ] `gh` CLI (opcional, para PRs desde terminal) — no está instalado
- [x] Repo `Joan-Acevedo/Orderflow` creado en GitHub, remoto configurado, Sprint 0 mergeado a `main`
      vía PR #1 (2026-08-22)

---

## 2. Arquitectura

### 2.1 Vista de contenedores (C4 nivel 2, va al README en Mermaid)

```mermaid
flowchart LR
    C[Client / k6 / Postman] -->|POST /api/v1/orders| OS

    subgraph app[OrderFlow]
      OS[order-service<br/>REST + outbox + saga state]
      IS[inventory-service]
      PS[payment-service]
      NS[notification-service]
    end

    OS -->|publish| MQ{{RabbitMQ<br/>topic: orderflow.events}}
    MQ --> IS
    MQ --> PS
    MQ --> NS
    MQ --> OS

    OS --- DB1[(order_db)]
    IS --- DB2[(inventory_db)]
    PS --- DB3[(payment_db)]
    NS --- DB4[(notification_db)]

    OS & IS & PS & NS -.->|OTLP| J[Jaeger]
    OS & IS & PS & NS -.->|/actuator/prometheus| P[Prometheus] --> G[Grafana]
```

### 2.2 Responsabilidad de cada servicio

| Servicio | Publica | Consume | Estado propio |
|---|---|---|---|
| `order-service` | `order.created.v1`, `order.confirmed.v1`, `order.cancelled.v1`, `order.timed_out.v1` | todos los `inventory.*` y `payment.*` (para agregar estado) | `orders`, `order_line`, `order_event_log`, `outbox_event`, `processed_message`, `idempotency_key` |
| `inventory-service` | `inventory.reserved.v1`, `inventory.reservation_failed.v1`, `inventory.released.v1` | `order.created.v1`, `payment.failed.v1`, `order.timed_out.v1` | `stock_item`, `stock_reservation`, `outbox_event`, `processed_message` |
| `payment-service` | `payment.succeeded.v1`, `payment.failed.v1`, `payment.refunded.v1` | `inventory.reserved.v1`, `order.timed_out.v1` | `payment`, `refund`, `timed_out_order`, `outbox_event`, `processed_message` |
| `notification-service` | — | `order.*` (fan-out: demuestra que agregar consumidores no toca a nadie) | `sent_notification`, `processed_message` |

**Regla de oro:** ningún servicio lee la base de otro. Nunca. Ni un `JOIN`, ni una entidad JPA compartida. `common-events` comparte **solo** DTOs de evento, jamás entidades.

### 2.3 Flujo feliz

```mermaid
sequenceDiagram
    participant C as Client
    participant O as order-service
    participant MQ as RabbitMQ
    participant I as inventory-service
    participant P as payment-service

    C->>O: POST /orders (Idempotency-Key)
    Note over O: TX: INSERT orders + INSERT outbox_event
    O-->>C: 201 {id, status: PENDING}
    O->>MQ: order.created.v1 (publicador del outbox)
    MQ->>I: order.created.v1
    Note over I: TX: processed_message + stock_reservation + outbox
    I->>MQ: inventory.reserved.v1
    MQ->>P: inventory.reserved.v1
    Note over P: gateway simulado (circuit breaker)
    P->>MQ: payment.succeeded.v1
    MQ->>O: payment.succeeded.v1
    Note over O: PENDING → INVENTORY_RESERVED → CONFIRMED
    O->>MQ: order.confirmed.v1
```

### 2.4 Flujo de compensación

```mermaid
sequenceDiagram
    participant P as payment-service
    participant MQ as RabbitMQ
    participant I as inventory-service
    participant O as order-service

    P->>MQ: payment.failed.v1 (reason: CARD_DECLINED)
    MQ->>O: payment.failed.v1 → status COMPENSATING
    MQ->>I: payment.failed.v1
    Note over I: libera stock_reservation (idempotente)
    I->>MQ: inventory.released.v1
    MQ->>O: inventory.released.v1 → status CANCELLED
    O->>MQ: order.cancelled.v1
```

**Coreografía, no orquestación** (ADR-004). Razón: 3 pasos, un solo camino de compensación, y el objetivo es mostrar acoplamiento por eventos. Se documenta el punto de inflexión: **a partir de ~5 pasos o con ramas condicionales la coreografía se vuelve ilegible** y conviene un orquestador (`order-service` como saga manager, o Temporal).

**Cómo quedó en la 3.9 (ADR-004).** `order-service` es el agregador de estado, no un orquestador: consume de vuelta los eventos y publica solo hechos de la orden, también `order.timed_out.v1`. Ningún evento nombra a su destinatario ni pide una acción. La segunda razón ya no se cumple: desde la 3.7 hay dos caminos de compensación. El ADR apunta lo que la coreografía costó en el Sprint 3 (el importe que reenvía inventario, ADR-009; los eventos adelantados, ADR-011; la compensación del timeout repartida en tres servicios, ADR-016 y ADR-017) y cuándo revisarla: al cuarto paso hacia delante, con la primera rama de negocio, o cuando la orden tenga que esperar a que payment termine de compensar.

### 2.5 Topología de RabbitMQ (declarada en código, nunca a mano en la UI)

```
Exchanges
  orderflow.events        topic     durable   ← todo el tráfico de negocio
  orderflow.retry         direct    durable   ← entrada a los escalones de retry
  orderflow.retry-return  direct    durable   ← salida de los escalones (TTL vencido)
  orderflow.dlx           direct    durable   ← dead letter exchange

Colas de trabajo (durables, ack manual, prefetch 10)
  q.inventory.order-created     ← order.created.v1, payment.failed.v1, order.timed_out.v1
  q.payment.inventory-reserved  ← inventory.reserved.v1, order.timed_out.v1
  q.order.saga                  ← inventory.#, payment.#
  q.notification.order          ← order.#

Escalones de retry (uno por cola de trabajo, x-message-ttl por escalón)
  q.<cola>.retry.5s    ttl=5000    → DLX orderflow.retry-return, rk=<cola>
  q.<cola>.retry.30s   ttl=30000   → idem
  q.<cola>.retry.2m    ttl=120000  → idem
  q.<cola>.retry.10m   ttl=600000  → idem

Dead letters (sin consumidor: se acumulan y se ven en métricas)
  q.<cola>.dlq         ← orderflow.dlx con rk=q.<cola>.dlq
                         (copia con diagnóstico, ADR-012; el DLX de la cola queda de respaldo)
                         replay → orderflow.retry-return con rk=q.<cola> (ADR-013)
```

**Por qué un escalón = una cola, y no TTL por mensaje en una sola cola** (ADR-005): RabbitMQ solo expira mensajes cuando llegan a la **cabeza** de la cola. Con TTL por mensaje en una cola única, un mensaje con TTL de 10 min bloquea detrás de sí a uno de 5 s (*head-of-line blocking*). Con una cola por escalón, cada cola tiene TTL uniforme y el problema desaparece. Alternativa descartada: plugin `rabbitmq_delayed_message_exchange` (dependencia de plugin y se pierde la visibilidad por escalón en las métricas). Desde septiembre de 2026 el plugin está archivado y depende de Mnesia, que ya no existe en RabbitMQ 4.3. El *delayed retry* nativo de las quorum queues (4.3) se evaluó en ADR-005. Se descarta porque exige migrar a quorum, su backoff es lineal y se activa con `requeue`, que prohíbe el invariante 3.

**Nota honesta sobre el jitter:** con escalones fijos el backoff queda *cuantizado* y no hay jitter real. Se documenta como decisión consciente: los mensajes entran a cada escalón en instantes distintos, así que ya se dispersan; y la defensa contra la estampida hacia el gateway de pagos es el **circuit breaker**, no el jitter. Si hiciera falta jitter estricto, la vía ya no es el plugin de delayed message (archivado, ADR-005): habría que evaluar el retraso de entrega que traen las quorum queues desde la 4.4.

**Los tiempos son configuración** (`orderflow.retry.tiers`; por defecto, los cuatro de arriba) y el nombre de cada cola sale de su TTL. Los argumentos de una cola durable no se pueden cambiar, así que otro TTL tiene que ser otra cola. Al cambiarlos, las colas viejas se vacían solas pero hay que borrarlas a mano. Los tests usan 100–400 ms con el perfil `it`.

**Tipo de cola:** clásicas durables. Las *quorum queues* son la opción moderna y su semántica de dead-lettering tiene matices; con el diseño de TTL por cola encajarían, así que se menciona en el ADR como evolución posible en lugar de complicar el sprint 3. *(Corregido en la 3.9, ADR-005: aquí decía que no soportan TTL por mensaje, y lo soportan desde RabbitMQ 3.10.)*

---

## 3. Contratos de eventos

### 3.1 Sobre CloudEvents 1.0 (en `common-events`)

```json
{
  "specversion": "1.0",
  "id": "01J8Z...",                       // ULID, = message_id de AMQP para deduplicar
  "source": "/orderflow/order-service",
  "type": "order.created.v1",
  "subject": "order/4f2a...",
  "time": "2026-08-21T14:08:00Z",
  "datacontenttype": "application/json",
  "dataschema": "orderflow://contracts/order.created.v1.json",
  "correlationid": "01J8Z...",            // extensión: mismo valor en toda la saga
  "causationid": "01J8Y...",              // extensión: id del evento que provocó este
  "data": { }
}
```

*(Corregido en la 4.9, ADR-008: el sobre llevaba la extensión `traceparent`. Siempre era `null` y
se quitó. La traza viaja en el header `traceparent` de AMQP, ADR-019.)*

- `id` viaja también como `message_id` de AMQP → es la clave de deduplicación.
- `type` es la **routing key**. Formato `<agregado>.<hecho>.v<n>` en minúsculas.
- `correlationid` = id del primer evento de la saga. Habilita `GET /orders/{id}/events` y el filtrado en Jaeger.

### 3.2 Catálogo de eventos

| type | Emisor | `data` (campos clave) |
|---|---|---|
| `order.created.v1` | order | `orderId`, `customerId`, `lines[{sku, qty, unitPrice}]`, `totalAmount`, `currency` |
| `inventory.reserved.v1` | inventory | `orderId`, `reservationId`, `lines[{sku, qty}]` |
| `inventory.reservation_failed.v1` | inventory | `orderId`, `reason` (`OUT_OF_STOCK` / `UNKNOWN_SKU`), `missing[{sku, requested, available}]` |
| `inventory.released.v1` | inventory | `orderId`, `reservationId`, `reason` (el del `payment.failed.v1` que la provocó, ADR-015) |
| `payment.succeeded.v1` | payment | `orderId`, `paymentId`, `amount`, `authorizationCode` |
| `payment.failed.v1` | payment | `orderId`, `reason` (`CARD_DECLINED` / `INSUFFICIENT_FUNDS` / `GATEWAY_TIMEOUT`), `retriable` |
| `payment.refunded.v1` | payment | `orderId`, `paymentId`, `refundId`, `amount`, `reason` (`SAGA_TIMEOUT`). Se devolvió el cobro de una orden vencida (ADR-017) |
| `order.confirmed.v1` | order | `orderId`, `confirmedAt` |
| `order.cancelled.v1` | order | `orderId`, `reason`, `cancelledAt` |
| `order.timed_out.v1` | order | `orderId`, `timedOutAt`. La saga venció; inventario devuelve lo apartado o deja una lápida (ADR-016), y payment devuelve el cobro o deja la suya (ADR-017) |

### 3.3 Versionado y compatibilidad (ADR-008)

- El `.v1` va **en el `type`**. Un consumidor se enlaza a `order.created.*` si acepta cualquier versión, o a `order.created.v1` si es estricto. *(Corregido en la 4.9: con dos `id`, un consumidor que acepte las dos versiones aplica el hecho dos veces. Ver abajo.)*
- **Cambio compatible** (añadir campo opcional): NO se sube versión.
- **Cambio incompatible** (quitar/renombrar campo, cambiar tipo o semántica): nueva versión `.v2`; el productor publica **ambas** durante la transición, los consumidores migran uno a uno, y se retira `.v1` cuando nadie la consume.
- JSON Schema de cada evento en `/contracts/<type>.json`. Un test valida que **todo** evento emitido cumple su schema → un cambio incompatible sin nueva versión rompe el build. *(Corregido en la 4.9: el test compara el DTO con el schema del mismo commit. Si los dos cambian a la vez, pasa.)*

**Cómo quedó en la 4.9 (ADR-008).**

- **Qué es compatible.** Se juzga desde el lector: un consumidor sin actualizar, o uno actualizado
  que recibe un mensaje de antes, desde un escalón o desde la DLQ.
  - Añadir un campo a `data` es compatible, y el record no lo exige no nulo.
  - Quitar o renombrar un campo, cambiar su tipo o su significado, pasar a opcional uno
    obligatorio o añadir un valor a un enum es incompatible y va a `.v2`. Con un enum, el lector
    viejo manda a la DLQ cada evento que traiga el valor nuevo.
- **La transición.** El productor escribe `.v1` y `.v2` en la misma transacción, **con el mismo `id`
  de sobre**. Un consumidor puede aceptar las dos. La primera que llega produce el efecto, y la
  segunda es un duplicado para `processed_message`. Así ningún orden de despliegue pierde ni
  duplica un hecho. La precondición es que un consumidor descarte sin marca los tipos que no
  maneja, como ya hacen la saga y notification.
- **Lo que para un cambio incompatible sin `.v2`** es la revisión del diff de `contracts/`, no un
  test. `EventCompatibilityTest` (common-events) ata las reglas al mapper: un campo o una extensión
  desconocidos se ignoran, un valor de enum desconocido o un campo obligatorio ausente se
  rechazan, y un booleano ausente se lee `false` sin avisar. `OrderTimelineIT` comprueba que un
  gemelo `.v2` que la saga no conoce no bloquea el `.v1` con el mismo `id`.
- **El `traceparent` del sobre se quitó, sin `.v2`.** Con `NON_NULL` nunca se había serializado, y
  un mensaje que lo traiga se sigue leyendo.
- **Límites.** Mientras dura una transición, el `id` es único por hecho y no por mensaje, lo que
  estira la letra de CloudEvents. ADR-009 añadió `amount` y `currency` como no nulos, a medias
  según esta regla; no hizo daño porque no había nada desplegado.

---

## 4. Modelo de datos (DDL de lo esencial)

### 4.1 Outbox (idéntica en los 3 servicios productores)

```sql
CREATE TABLE outbox_event (
    id              uuid        PRIMARY KEY,
    aggregate_type  text        NOT NULL,
    aggregate_id    text        NOT NULL,
    event_type      text        NOT NULL,
    payload         jsonb       NOT NULL,               -- el CloudEvent completo
    headers         jsonb       NOT NULL DEFAULT '{}',  -- traceparent, correlationid
    created_at      timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz,
    attempts        int         NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error      text
);
-- índice parcial: solo lo pendiente, que es lo único que se consulta
CREATE INDEX idx_outbox_pending ON outbox_event (next_attempt_at, created_at)
    WHERE published_at IS NULL;
```

### 4.2 Deduplicación (idéntica en los 4 consumidores)

```sql
CREATE TABLE processed_message (
    consumer_name text        NOT NULL,
    message_id    text        NOT NULL,   -- ULID del sobre CloudEvents
    processed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);
```

La PK compuesta **es** la garantía. Se limpia con un job (`processed_at < now() - 30 days`).

> Corregido en la tarea 2.1: `message_id` es `text`, no `uuid`. El id del sobre es un ULID de
> 26 caracteres en base32 y no cabe en una columna `uuid`. Convertirlo era posible (128 bits en
> ambos casos) pero deja la tabla ilegible frente al log de eventos a cambio de nada.

### 4.3 order-service

```sql
CREATE TABLE orders (
    id                uuid PRIMARY KEY,
    customer_id       uuid NOT NULL,
    status            text NOT NULL,               -- ver máquina de estados
    total_amount      numeric(12,2) NOT NULL,
    currency          char(3) NOT NULL,
    correlation_id    text NOT NULL,
    version           bigint NOT NULL DEFAULT 0,   -- @Version, bloqueo optimista
    created_at        timestamptz NOT NULL DEFAULT now(),
    status_changed_at timestamptz NOT NULL DEFAULT now()
);
-- soporta el job de timeout de saga
CREATE INDEX idx_orders_stuck ON orders (status, status_changed_at)
    WHERE status NOT IN ('CONFIRMED','CANCELLED');

CREATE TABLE order_line (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL REFERENCES orders(id),
    sku text NOT NULL,
    qty int NOT NULL CHECK (qty > 0),
    unit_price numeric(12,2) NOT NULL
);

CREATE TABLE order_event_log (                     -- timeline consultable (RF-12)
    id bigserial PRIMARY KEY,
    order_id uuid NOT NULL,
    event_type text NOT NULL,
    from_status text,
    to_status text,
    payload jsonb,
    occurred_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE idempotency_key (                     -- header Idempotency-Key del POST
    key text PRIMARY KEY,
    request_fingerprint text NOT NULL,
    order_id uuid NOT NULL,
    response_status int NOT NULL,
    response_body jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
```

### 4.4 Máquina de estados de la orden

```
PENDING ── inventory.reserved ───────────► INVENTORY_RESERVED
PENDING ── inventory.reservation_failed ─► CANCELLED (reason OUT_OF_STOCK)
PENDING ── timeout(saga) ────────────────► CANCELLED (reason SAGA_TIMEOUT)

INVENTORY_RESERVED ── payment.succeeded ─► CONFIRMED
INVENTORY_RESERVED ── payment.failed ────► COMPENSATING
INVENTORY_RESERVED ── timeout(saga) ─────► COMPENSATING

COMPENSATING ── inventory.released ──────► CANCELLED

CONFIRMED = terminal      CANCELLED = terminal
```

Las transiciones se validan **en el dominio**, no en el listener. Un evento fuera de orden **no** es un error, pero no todos se tratan igual. Cambió en la tarea 3.2b (ADR-011): antes se ignoraba cualquier transición inválida.

Cada evento es una transición concreta, con origen y destino (`SagaTransition`). Al llegar, se compara el estado actual con el de **origen**:

| Llega | Cuándo | Qué se hace |
|---|---|---|
| a tiempo | la orden está en el origen | se aplica |
| **adelantado** | el origen aún es alcanzable (`OrderStatus.precedes`) | se lanza una excepción transitoria → escalón de retry. Se revierte también la marca de `processed_message` |
| **tardío** | el origen ya no es alcanzable | `IGNORED_OUT_OF_ORDER` en `order_event_log` y ack |

Ejemplo: `payment.succeeded` con la orden en `PENDING` es adelantado (falta la reserva, que puede estar esperando en un escalón). El mismo evento con la orden en `CANCELLED` es tardío. Un adelantado cuyo predecesor no llega agota los escalones y acaba en la DLQ, visible y reprocesable. El timeline guarda desenlaces, no intentos: los intentos adelantados se revierten y solo se ven en métricas y logs. Que el sistema tolere el desorden es parte de la garantía que se vende.

Hace falta el origen, y no solo el destino, porque `CANCELLED` tiene dos entradas. Mirando solo el destino, un `inventory.released` con la orden en `PENDING` la cancelaba.

### 4.5 inventory-service

```sql
CREATE TABLE stock_item (
    sku text PRIMARY KEY,
    available int NOT NULL CHECK (available >= 0),
    reserved  int NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    version   bigint NOT NULL DEFAULT 0
);

CREATE TABLE stock_reservation (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,   -- ← idempotencia de negocio, no solo de mensaje
    status text NOT NULL,            -- RESERVED | RELEASED
    lines jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz
);
```

El `UNIQUE (order_id)` es la **segunda** línea de defensa contra duplicados: aunque fallara `processed_message`, la base impide una reserva doble. Idempotencia en dos capas — el mismo principio que en Reservo aplicarás con el constraint `EXCLUDE`.

Desde la 3.7 (ADR-016) la tabla guarda también **lápidas**: si `order.timed_out.v1` llega antes que `order.created.v1`, se inserta una reserva `RELEASED` sin líneas (`lines = '[]'`). El `order.created.v1` tardío encuentra la fila y no aparta stock para una orden ya cancelada. Un informe que cuente reservas tiene que filtrarlas.

---

## 5. Los cuatro mecanismos núcleo (detalle de implementación)

### 5.1 Outbox transaccional

**Escritura** — un único método de aplicación, misma transacción:

```java
@Transactional
public OrderResponse create(CreateOrderCommand cmd) {
    Order order = Order.create(cmd);              // dominio puro
    orderRepository.save(order);
    outbox.append(order.pullDomainEvents());      // MISMO tx → atómico
    return OrderResponse.from(order);
}
```

Nunca `rabbitTemplate.send()` dentro de un `@Transactional` de negocio: la BD y el broker no comparten transacción, y un rollback dejaría un evento publicado sin orden (o al revés).

**Publicador** (job cada 200 ms; opcional `LISTEN/NOTIFY` para bajar latencia):

```sql
SELECT * FROM outbox_event
 WHERE published_at IS NULL AND next_attempt_at <= now()
 ORDER BY created_at
 LIMIT 100
 FOR UPDATE SKIP LOCKED;
```

`FOR UPDATE SKIP LOCKED` permite **N instancias del publicador sin duplicar trabajo**: cada una toma un lote distinto y las filas bloqueadas se saltan en vez de esperar (RF-03).

Secuencia: `SELECT … SKIP LOCKED` → publicar con **publisher confirms** → `UPDATE … SET published_at = now()` → commit. Si el confirm no llega, la fila queda sin marcar y se reintenta → **puede haber duplicados**. Eso es correcto y deliberado: se garantiza *at-least-once* y la duplicación la absorbe la idempotencia del consumidor. Escribirlo así en el README vale más que decir "exactly-once" (que end-to-end no existe).

**Trade-off a documentar (ADR-002):** `SKIP LOCKED` rompe el orden estricto entre eventos del mismo agregado. Como los consumidores toleran desorden (§4.4), es aceptable. Si hiciera falta orden por agregado: un solo publicador, o particionar el lote por `hash(aggregate_id)`.

**Alternativa descartada:** CDC con Debezium — correcto y con mejor latencia, pero añade Kafka Connect a la infraestructura; el objetivo es mostrar el patrón, no operar Debezium.

**Métricas del outbox:** `orderflow.outbox.pending` (gauge) y `orderflow.outbox.lag.seconds` (edad del evento pendiente más antiguo). El *lag* es la señal de salud más importante del sistema.

### 5.2 Idempotencia del consumidor

Envoltorio reutilizable en `common-messaging`:

```java
@Transactional
public void handle(IncomingEvent event) {
    int inserted = processedMessages.tryMark(consumerName, event.id());  // INSERT ... ON CONFLICT DO NOTHING
    if (inserted == 0) {
        duplicateCounter.increment();
        return;                        // ya procesado → ack y a otra cosa
    }
    delegate.handle(event);            // efecto de negocio, MISMO tx
}
```

El orden importa: la marca y el efecto **comitean juntos**. Si el efecto falla, se revierte también la marca y el reintento vuelve a procesar.

**Límite honesto que hay que documentar:** cuando el efecto es externo (enviar un email), la marca y el efecto no pueden ser atómicos. `notification-service` declara *at-least-once* en el envío y deduplica por `(order_id, notification_type)` con índice único, aceptando la ventana de un email repetido si el proceso muere entre el envío y el commit.

**Cómo quedó en la 4.4 (ADR-022).**

- **Qué avisa.** Cada uno de estos eventos manda un email:
  - `order.created.v1`: orden recibida, con las líneas y el total.
  - `order.confirmed.v1`: orden confirmada.
  - `order.cancelled.v1`: orden cancelada, con el motivo.

  `order.timed_out.v1` y cualquier otro `order.*` se confirman sin email y sin marca, porque un vencimiento siempre acaba en un `cancelled`. Un mensaje sin tipo va a la DLQ.
- **A quién.** Los eventos no traen datos de contacto, y añadirlos obligaría a tocar
  `order-service`. Todos los avisos van a un buzón fijo (`ORDERFLOW_NOTIFICATION_TO`, por defecto
  `customers@orderflow.test`). El `orderId` va en el asunto y en el header `X-Orderflow-Order-Id`.
  El texto está en inglés.
- **La garantía.** Todo ocurre dentro de la transacción del `IdempotentHandler`:
  1. Se marca el mensaje.
  2. Se ejecuta `INSERT … ON CONFLICT DO NOTHING` en `sent_notification`, con
     `UNIQUE (order_id, notification_type)`.
  3. Si la fila es nueva, se envía por SMTP.

  Si el envío falla, se revierte todo. Si el proceso muere entre el `250 OK` y el commit, el email
  se repite: es la ventana *at-least-once* descrita arriba. La clave de negocio cubre además el mismo
  hecho con otro `message_id`, y un replay posterior a la purga de `processed_message`.
- **El SMTP también se clasifica.** Un 5xx es permanente y va a la DLQ al primer intento. Un 4xx,
  un timeout o una conexión rechazada van al escalón siguiente. Spring no pone el código en la cadena
  de causas; `SmtpReplyCodes` lo saca de `getMessageExceptions()`. Los timeouts SMTP son de 5 s,
  porque el envío ocurre con la transacción abierta.
- **Mailpit y no MailHog.** MailHog no se mantiene desde 2020. Mailpit v1.35.1 usa los mismos
  puertos (SMTP 1025, UI 8025). Su modo *chaos* hace que el SMTP rechace con el código que se le
  pida, y así se prueba un 4xx frente a un 5xx.
- **Sin outbox ni JPA.** No publica eventos, así que excluye las autoconfiguraciones del outbox de
  `common-messaging`; si no, las métricas de la 4.3 muestrearían una tabla que no existe. Escribe su
  tabla con `JdbcTemplate`. Aun así lleva `publisher-confirm-type: simple`, porque las copias a retry
  y a la DLQ se publican con confirm.
- **Observabilidad.** Sirve actuator en el 8184 y Prometheus lo raspa. En Jaeger, su consumo cuelga
  de los envíos de `order.created` y `order.confirmed`.
- **Las pruebas.**
  - `NotificationIT` (notification-service, contra Mailpit en Testcontainers) comprueba:
    - un email por hito;
    - `timed_out` y un tipo desconocido no envían email ni dejan marca;
    - 20 entregas del mismo mensaje producen un email, y el mismo hecho con otro id en paralelo, también;
    - un JSON roto o sin tipo va a la DLQ al primer intento;
    - un 451 se reintenta y el email sale al volver el servidor;
    - un 550 va a la DLQ sin fila ni marca;
    - los timeouts SMTP están configurados.
  - `NotificationTest` y `SmtpReplyCodesTest` prueban el texto del aviso y la lectura del código SMTP.
  - En el e2e, `HappyPathIT` y `CompensationIT` esperan los avisos, y `TracePropagationIT` y
    `MetricsContractIT` cuentan con el cuarto servicio. El SMTP se pasa solo al contexto de
    notification, porque los cuatro comparten classpath.
- **Límites.**
  - Un email puede repetirse (ver arriba).
  - Con un SMTP colgado, el envío retiene una conexión del pool hasta 15 s.
  - Un destinatario mal configurado manda todos los avisos a la DLQ hasta que se corrige; después
    se recuperan con el replay.
  - Mailpit no cuenta en `SMTPRejected` los rechazos de su modo chaos, así que los tests miran el
    contador de fallos del consumidor.

**Cómo quedó en la 4.9 (ADR-006).** La semántica de punta a punta queda escrita en un solo sitio:
cada salto entrega al menos una vez, y el efecto en la base de datos del consumidor ocurre una vez
por `(consumidor, message_id)`. No se promete exactly-once ni orden. Un efecto que sale de la base
de datos (el email, el cobro) es al menos una vez.

- **Los cinco caminos por los que se repite un mensaje.** Todos menos el tercero tienen un test que
  los provoca:
  1. el confirm del outbox perdido;
  2. la caída entre el commit y el ack;
  3. la copia a un escalón o a la DLQ confirmada con el ack perdido;
  4. el replay que muere antes del `basicAck`;
  5. el reenvío manual.
- **Lo que deja escrito como coste:**
  - nada en el build comprueba que un listener pase por `IdempotentHandler`;
  - la segunda capa de idempotencia es distinta en cada handler, y cuenta cuando se programe la
    purga;
  - el simulador de pagos no deduplica por `orderId`, como haría un proveedor real;
  - "no se pierde" depende del disco de un solo nodo de RabbitMQ;
  - un mensaje en la DLQ no está entregado.

**Configuración obligatoria del listener:**

```yaml
spring.rabbitmq.listener.simple:
  acknowledge-mode: manual         # NUNCA auto
  prefetch: 10
  concurrency: 2
  max-concurrency: 8
  default-requeue-rejected: false  # el reject va al DLX, no vuelve a la cola
```

`default-requeue-rejected: true` + excepción persistente = bucle infinito a máxima velocidad. Es el error clásico de RabbitMQ y merece un párrafo en el README.

### 5.3 Reintentos, clasificación de errores y DLQ

```java
sealed interface ProcessingOutcome {
    record Ok()                          implements ProcessingOutcome {}
    record Transient(Throwable cause)    implements ProcessingOutcome {}  // → retry
    record Permanent(Throwable cause)    implements ProcessingOutcome {}  // → DLQ ya
}
```

Los consumidores no devuelven este tipo: lanzan, y un clasificador central traduce la excepción
(ADR-010). Solo se enumera lo permanente; todo lo demás es transitorio.

| Clase | Ejemplos | Acción |
|---|---|---|
| **Transitorio** | timeout de BD, `CannotAcquireLock`, broker o gateway caído, 503 | escalón de retry siguiente |
| **Permanente** | JSON malformado, `type` desconocido, validación fallida | DLQ inmediata |

Dos matices, decididos en la 3.1: un SKU inexistente no es un error sino un desenlace de negocio
(`inventory.reservation_failed.v1` con `UNKNOWN_SKU`), y `q.order.saga` descarta con ack los tipos
que no conoce porque está enlazada con comodines.

Un JSON malformado no mejora esperando 10 minutos. Esta clasificación es el detalle que distingue "puse un `@Retryable`" de "diseñé la política de fallos".

**Flujo del interceptor:**

1. Leer `x-retry-count` del header (0 si ausente).
2. Transitorio y `count < 4` → publicar a `orderflow.retry` con rk `q.<cola>.retry.<escalón[count]>`, header `x-retry-count = count+1`, y **ack del original** solo cuando el broker confirma que la copia está en la cola (confirm + `mandatory`: sin él, una copia sin cola de destino se descarta y se confirma igual). El primer reintento graba `x-original-exchange` y `x-original-routing-key`, porque al volver el mensaje llega por `orderflow.retry-return`. Si la copia no se confirma, el original va a la DLQ.
3. Transitorio con `count >= 4`, o permanente → publicar a `orderflow.dlx` con rk `q.<cola>.dlq` (confirm + `mandatory`, `PERSISTENT`) y headers de diagnóstico (ADR-012). **Ack del original** solo si la copia queda en la DLQ; si no, `basicNack` sin requeue y el mensaje llega por el DLX de la cola, sin diagnóstico pero entero.

| Header | Contenido |
|---|---|
| `x-death-reason` | `permanent` · `retries-exhausted` · `retry-unavailable` (la copia de retry no quedó a salvo) |
| `x-exception-class`, `x-exception-message` | de la **causa raíz** de la cadena; mensaje cortado a 4 KB |
| `x-stacktrace` | traza de la excepción que lanzó el consumidor, cortada a 4 KB en UTF-8 sin partir caracteres |
| `x-original-exchange`, `x-original-routing-key` | los grabados por el retry, o los de la entrega si no hay |
| `x-failed-at`, `x-retry-count` | `Instant` ISO-8601 en UTC · reintentos hechos |

La copia no lleva el historial del broker (`x-death`…): RabbitMQ 4 descarta el que publica un cliente.

**Circuit breaker** (Resilience4j, ADR-014) alrededor del cliente del gateway en `payment-service`: `slidingWindowSize=20`, `failureRateThreshold=50`, `waitDurationInOpenState=10s`, `permittedNumberOfCallsInHalfOpenState=3`. Cuenta como fallo lo que dice que el gateway no está sano (el timeout y las excepciones); una tarjeta rechazada es la respuesta de un gateway sano y no cuenta. Con el circuito **abierto** el gateway devuelve `GatewayOutcome.NotAttempted`, que se trata como transitorio → el mensaje va al escalón de retry en vez de martillar el gateway. Métrica `resilience4j.circuitbreaker.state{name, state}` desde la 3.5; el panel de Grafana, con la 4.3.

**Administración de la DLQ (RF-10, ADR-013):** la DLQ **no tiene consumidor** (así se acumula y se ve en métricas y alertas). El endpoint vive en `order-service`, el que tiene la API, y administra las cuatro DLQ. El mecanismo está en `common-messaging` (`DeadLetterBrowser`, `DeadLetterReplayer`). Las dos rutas solo aceptan colas `*.dlq` (400 si no) y responden 404 si la cola no existe.

- `GET /api/v1/admin/dlq/{queue}?limit=10` (máx. 100) → *peek* vía API HTTP de management de RabbitMQ (`ackmode=ack_requeue_true`). Devuelve, en el orden de la cola, `messageId`, `type`, `deathReason` (null en los que llegaron por el DLX nativo), todos los headers y el payload. No consume: los mensajes vuelven a su sitio marcados como `redelivered`.
- `POST /api/v1/admin/dlq/{queue}/replay?count=1` (máx. 100) → `basicGet(autoAck=false)` → copia confirmada (confirm + `mandatory`) a `orderflow.retry-return` con rk `q.<cola>` → `basicAck`. Va **solo a la cola que falló**: republicar a `x-original-*` lo repartiría a todos los consumidores de ese `type`. La copia pierde el diagnóstico y el historial del broker, lleva `x-retry-count=0` y `x-replayed-at`, y conserva `message_id`, `type`, `traceparent` y `x-original-*`. Si el broker no acepta la copia: `basicNack(requeue=true)`, el replay se para y se responde 503 con lo ya republicado. Si el proceso muere entre el confirm y el ack, el mensaje queda en la cola de trabajo y en la DLQ: **la idempotencia lo cubre**. Documentado en ADR-013, no escondido.

**Simulador de pagos con fallos deterministas** (clave para que la demo sea reproducible):

```yaml
payment.simulator:
  latency-ms: 80
  rules:                                # se evalúan por monto → el demo elige el resultado
    - when-amount-ends-with: ".13"  then: CARD_DECLINED    # permanente
    - when-amount-above: 5000       then: GATEWAY_TIMEOUT  # transitorio
    - when-amount-ends-with: ".99"  then: FLAKY_3_TIMES    # falla 3 veces y luego pasa
  default: SUCCESS
```

Más `POST /api/v1/admin/simulator` para cambiar el modo en caliente durante el video.

### 5.4 Saga, compensación y timeout

- El estado agregado vive en `order-service`, que consume de vuelta todos los eventos (`q.order.saga`).
- **Timeout de saga (RF-11):** job cada 30 s → órdenes en estado no terminal con `status_changed_at < now() - 2 min` → emitir compensación (`PENDING` → `CANCELLED(SAGA_TIMEOUT)`; `INVENTORY_RESERVED` → `COMPENSATING` + evento que dispara la liberación de stock). Con réplicas, envolver con **ShedLock** (pieza que se reutiliza en Reservo).
- La compensación es **idempotente y conmutativa**: liberar una reserva ya liberada es un no-op que hace ack.
- **Cómo quedó en la 3.6 (ADR-015).** `inventory-service` consume `payment.failed.v1` por `q.inventory.order-created`. Carga la reserva con `FOR UPDATE` y, si sigue `RESERVED`, bloquea el stock en orden de SKU, pasa `reserved → available`, deja la reserva `RELEASED` con `released_at` y escribe `inventory.released.v1` en el outbox, todo en la misma transacción. El estado de la reserva es la segunda capa de idempotencia: una liberación con otro `message_id` sobre una reserva ya liberada hace ack **sin reemitir** el evento. El `reason` de la liberación es el del pago (`CARD_DECLINED`…), y `order-service` lo copia a `order.cancelled.v1`. Un `payment.failed.v1` sin reserva es causalmente imposible y va a la DLQ al primer intento. Lo mismo un almacén descuadrado (`StockMismatchException`): con las filas bloqueadas, reintentar no lo arregla. **Límite:** es idempotente pero no conmutativa en sentido fuerte. Una liberación que llegara antes que la reserva iría a la DLQ, y la reserva posterior apartaría stock para una orden cancelada. Hoy no puede pasar; el timeout de la 3.7 desde `PENDING` crea ese caso y tendrá que resolverlo. *(Resuelto en la 3.7 con la lápida, ADR-016.)*
- **Cómo quedó en la 3.7 (ADR-016).**
  - **El job.** `SagaTimeoutJob` corre en `order-service` con `@Scheduled` (30 s) y `@SchedulerLock("saga-timeout")`, con ShedLock 6.12.0 (la 7.x arrastra Spring 7). Busca hasta 100 órdenes `PENDING`/`INVENTORY_RESERVED` con `status_changed_at` de hace más de 2 min y vence cada una en su propia transacción. La orden se carga con `FOR UPDATE` y se vuelve a comprobar que sigue parada: si un evento la movió entre medias, no se toca. Esa comprobación, y no ShedLock, es lo que hace inocuo que dos barridos coincidan. ShedLock solo evita trabajo repetido, y además suelta el cerrojo sin mirar quién lo tiene.
  - **Lo que emite.** Desde `PENDING`, la orden pasa a `CANCELLED` y salen `order.timed_out.v1` y `order.cancelled.v1(SAGA_TIMEOUT)`. Desde `INVENTORY_RESERVED`, la orden pasa a `COMPENSATING` y sale `order.timed_out.v1`. El vencimiento queda en el timeline como una entrada más.
  - **Inventario.** Consume `order.timed_out.v1`. Con la reserva `RESERVED`, la libera como en la 3.6 con `reason SAGA_TIMEOUT`, y la saga cierra `COMPENSATING → CANCELLED(SAGA_TIMEOUT)`. Con la reserva `RELEASED`, no hace nada. Sin reserva, deja la lápida de §4.5.
  - **La tabla `shedlock`.** Usa `timestamptz` y la hora de la JVM (invariante 10).
  - **En los tests.** El perfil `it` apaga el job. Solo lo enciende `SagaTimeoutIT`, que cierra su contexto al terminar.
  - **Límite: una orden cancelada por timeout puede acabar cobrada.** Hay tres casos:
    - `payment-service` estaba caído y al volver procesa el `inventory.reserved.v1` que tenía en cola;
    - el cobro se salva en el tercer o cuarto escalón de retry (con 2 min, el umbral es menor que la escalera de 12 min 35 s);
    - la orden vence en `PENDING` porque inventario estaba caído o `order.created.v1` no salía del outbox. Los dos eventos llegan a inventario en orden, así que la lápida no actúa: se reserva, se cobra y luego se devuelve el stock.

    El cobro llega tarde y se ignora (ADR-011), y no hay reembolso. Queda para la tarea 3.7b. *(Resuelto en la 3.7b con el reembolso y la lápida de payment, ADR-017.)*
- **Cómo quedó en la 3.7b (ADR-017).**
  - **El evento.** `q.payment.inventory-reserved` se enlaza también a `order.timed_out.v1`. El consumidor sigue siendo `payment.inventory-reserved`, como en inventario.
  - **El cerrojo.** El cobro y el vencimiento empiezan con `pg_advisory_xact_lock` sobre una clave derivada del `orderId`, dentro de la transacción del `IdempotentHandler`. El segundo en llegar espera al primero y lee lo que comiteó. Así, si la lápida gana, el cobro no llega a llamar al gateway. Un choque en un `UNIQUE`, como en inventario, llegaría tarde: el gateway ya habría cobrado.
  - **El vencimiento.** Deja la lápida en `timed_out_order`, haya cobro o no. Con un cobro `SUCCEEDED` sin devolver, llama a `gateway.refund()`, guarda la fila en `refund` (`UNIQUE (payment_id)`) y escribe `payment.refunded.v1(reason SAGA_TIMEOUT)` en el outbox. Con el cobro `FAILED`, inexistente o ya devuelto, hace ack sin evento.
  - **El cobro.** Con lápida, hace ack sin llamar al gateway y sin evento.
  - **El gateway.** `refund()` pasa por el mismo circuit breaker que el cobro. Con el circuito abierto es transitorio, y si los escalones se agotan el vencimiento acaba en la DLQ. El simulador siempre devuelve el dinero.
  - **Lo que no cambia.** `payment` y `Payment` siguen inmutables: la devolución es otro hecho, con su propio id. `order-service` recibe `payment.refunded.v1` por `payment.#` y lo descarta con ack, así que el timeline no muestra la devolución.

---

## 6. Estructura del monorepo

```
orderflow/
├── README.md                      # español, es el producto (en inglés, rama `english`)
├── CLAUDE.md                      # reglas para el agente (ver docs/AGENTS.md)
├── settings.gradle.kts
├── build.gradle.kts               # convenciones: java 21, spotless, jacoco, test
├── gradle/libs.versions.toml      # version catalog: una sola fuente de versiones
├── Dockerfile  .dockerignore      # imagen de los 4 servicios, compilada dentro de Docker (ADR-024)
├── .github/workflows/ci.yml
├── .gitignore  .gitattributes  .editorconfig
├── .claude/                       # ver docs/AGENTS.md
├── contracts/                     # JSON Schema de cada evento, versionado
│   ├── order.created.v1.json
│   └── ...
├── libs/
│   ├── common-events/             # sobre CloudEvents + DTOs (records) + validación de schema
│   ├── common-messaging/          # outbox (append + publisher), IdempotentHandler, topología,
│   │                              # clasificación de errores, retry/DLQ, propagación de traza
│   └── common-testing/            # AbstractIntegrationTest (Testcontainers), fixtures, Awaitility, reglas de ArchUnit
├── services/
│   ├── order-service/
│   │   └── src/main/java/.../order/
│   │       ├── domain/            # Order, OrderStatus, transiciones, eventos. CERO Spring
│   │       ├── application/       # casos de uso, @Transactional, puertos
│   │       └── infrastructure/    # controllers, JPA, listeners AMQP, config
│   ├── inventory-service/
│   ├── payment-service/
│   └── notification-service/
├── e2e-tests/                     # solo src/test: levanta los servicios juntos y prueba la saga
├── infra/
│   ├── docker-compose.yml         # rabbit, postgres, jaeger, prometheus, grafana, mailpit, servicios, web
│   ├── postgres/init-databases.sh # crea 4 BD + 4 usuarios
│   ├── prometheus/prometheus.yml
│   └── grafana/provisioning/      # datasource + dashboards JSON versionados
├── web/                           # front de prueba: public/ (HTML, JS, CSS) + nginx/ (proxy), §15
├── tools/
│   ├── bruno/                     # colección de la API en YAML de OpenCollection (ADR-025)
│   ├── demo/demo.sh               # flujo feliz + 3 flujos de fallo, salida legible
│   └── k6/                        # create-orders.js + prometheus.js + run.sh (ADR-023)
└── docs/
    ├── PLAN.md  AGENTS.md  carga-k6.md
    ├── adr/ADR-000..027.md
    └── img/                       # capturas de Jaeger, Grafana, k6
```

**Arquitectura hexagonal ligera:** `domain` no importa nada de Spring ni de JPA. Se verifica con un test de ArchUnit de 5 líneas — gran señal de criterio por muy poco esfuerzo.

**Cómo quedó al cerrar el repositorio (ADR-026).** El test de ArchUnit no se había escrito en el
Sprint 2. `CLAUDE.md` lo daba por hecho, y el README lo tenía como limitación.

- **La regla de `domain/`.** Es una lista blanca: `domain/` solo depende de `java..` y de
  `com.orderflow..domain..`. Además de los frameworks, deja fuera el contrato de eventos y
  cualquier dependencia hacia `application/`. Vive en `common-testing`
  (`ReglasDeArquitectura.DOMINIO_PURO`), y cada servicio la ejecuta en su `ArquitecturaTest` sobre
  el código de producción. Los cuatro `domain/` ya la cumplían.
- **La prueba de la regla.** `ReglasDeArquitecturaTest` comprueba que detecta un dominio con
  Spring y uno que depende de `application/`, y que falla si no encuentra clases de dominio.
- **Cero H2.** RNF-10 no es un test. El plugin de convención añade a `implementation` una
  restricción `rejectAll()` sobre H2, HSQLDB y Derby. Si alguna entra en un classpath, directa o
  transitivamente, Gradle no lo resuelve y el build se para con el motivo.
- **La versión.** ArchUnit queda en 1.4.1, porque la 1.4.2+ impondría JUnit Platform 1.14 sobre el
  1.12.2 del BOM.
- **Límites.**
  - Un servicio nuevo necesita su `ArquitecturaTest`.
  - La restricción de Gradle se comprobó a mano: no hay un test automático que la haga fallar.

---

## 7. Estrategia de pruebas

### 7.1 Pirámide

| Nivel | Qué prueba | Herramientas | Dónde vive |
|---|---|---|---|
| **Unitario de dominio** | máquina de estados, reglas de reserva, clasificación de errores, política de retry | JUnit 5 + AssertJ puro (sin Spring) | `domain/` de cada servicio |
| **Slice** | mapeo JPA, serialización del CloudEvent, validación contra JSON Schema | `@DataJpaTest` + Testcontainers, `@JsonTest` | por servicio |
| **Integración** | flujo completo dentro de un servicio: consume mensaje → efecto en BD → evento en outbox | `@SpringBootTest` + Postgres y RabbitMQ en Testcontainers | por servicio |
| **End-to-end** | los servicios de la saga juntos (3 desde 2.7; `notification` se suma en la 4.4) | módulo `e2e-tests`: un contexto de Spring por servicio en la misma JVM, cada uno con su BD y su usuario | `e2e-tests` |
| **Caos** | ver §7.3 | Testcontainers manipulando contenedores | `e2e-tests`, tag `chaos` |
| **Carga** | 500 órdenes/min, p95 del POST | k6 en contenedor | `tools/k6` |

**Prohibido H2.** Todo lo que toque SQL usa Postgres real vía Testcontainers (RNF-10). Es una de las señales de seniority más baratas de obtener. *(Desde ADR-026 lo impone el build: el plugin de convención rechaza H2, HSQLDB y Derby en cualquier classpath.)*

`common-testing` expone:

```java
@SpringBootTest
@Testcontainers
public abstract class AbstractIntegrationTest {
    // contenedores static → se comparten entre clases de test de la misma JVM
    // @ServiceConnection para Postgres y RabbitMQ (cero configuración manual de propiedades)
    // helpers: publish(event), awaitEventPublished(type), awaitStatus(orderId, status)
}
```

Con `testcontainers.reuse.enable=true` en `~/.testcontainers.properties` la suite local baja de minutos a segundos. En CI se deja sin reuse.

### 7.2 Los tests que son el argumento de venta

Estos cinco no se recortan nunca. Cada uno se enlaza desde el README:

1. **`OutboxAtomicityIT`** — el broker está parado al crear la orden → la orden existe y el `outbox_event` sigue pendiente; al levantar el broker se publica solo. *Prueba RNF-01.*
2. **`DuplicateDeliveryIT`** — publica el mismo `message_id` 50 veces en paralelo → exactamente 1 `stock_reservation` y 49 duplicados contados. *Prueba RNF-02 / RF-06.*
3. **`RetryAndDlqIT`** — gateway en fallo permanente → el mensaje recorre los 4 escalones (perfil de test con TTLs reducidos) y aterriza en la DLQ con los headers correctos (ADR-012).
4. **`CompensationIT`** (`e2e-tests`) — `CARD_DECLINED` → el stock vuelve a su valor inicial y la orden queda `CANCELLED` en < 30 s (Awaitility). *Prueba RNF-03.* Se llamaba `CompensationTest` en el plan; es un test de integración y sigue la convención `*IT`.
5. **`ContractComplianceTest`** — todo evento emitido valida contra su JSON Schema en `/contracts`. *Prueba RNF-09.*

### 7.3 Pruebas de caos (el diferenciador)

| Escenario | Cómo se provoca | Aserción |
|---|---|---|
| Broker caído a mitad de proceso | `rabbitContainer.stop()` … `start()` | ninguna orden queda inconsistente; el outbox drena solo |
| Consumidor muere tras el efecto y antes del ack | excepción justo después del commit del handler | redelivery → duplicado detectado → 1 solo efecto |
| Postgres caído durante la publicación | `pgContainer.stop()` … `start()` | los eventos siguen pendientes, nada se pierde |
| Mensaje duplicado a mano | publicar el mismo `id` N veces | 1 efecto |
| Mensaje envenenado (JSON roto) | publicar payload inválido | va a DLQ **al primer intento**, no reintenta 4 veces |
| Saga estancada | matar `payment-service` | el timeout compensa y cancela la orden. Al volver, `payment-service` no deja la orden cobrada: o no la cobra o devuelve el cobro con `payment.refunded.v1` (ADR-017) |

Se ejecutan en un job separado de CI (`chaos`) porque son lentos. Van con tag JUnit `@Tag("chaos")`.

**Cómo quedó en la 3.8 (ADR-018).**

- **Dónde y con qué configuración.** Las clases `*ChaosIT` de `e2e-tests` corren sobre la misma `OrderflowStack` que el flujo feliz, **con la configuración de producción**. Las esperas cubren el backoff real del outbox y los escalones reales. La espera máxima para la recuperación es `SagaDriver.LIMITE_RECUPERACION`, de 3 min.
- **Cómo se rompe cada pieza.**
  - El broker y Postgres se paran y se arrancan con `docker stop`/`start` del contenedor real (`ContainerLifecycle`, que ahora también sabe esperar a Postgres).
  - `payment-service` se apaga cerrando su contexto, o se deja vivo sin consumir parando sus listeners.
  - La muerte entre el commit y el ack la provoca `CaidaAntesDelAck`. Envuelve el `ManualAckDispatcher` y, armado para un mensaje, convierte su `basicAck` en el cierre del canal físico. El broker lo reentrega marcado `redelivered`. El plan decía "excepción justo después del commit", pero esa excepción la clasifica el dispatcher y acaba en un escalón de retry, no en una reentrega del broker.
- **Qué prueba cada test.** Cada uno fuerza una parte determinista para no pasar en verde sin haber roto nada.

| Escenario | Test | Lo determinista |
|---|---|---|
| Broker caído | `BrokerRestartChaosIT` | 5 órdenes en vuelo y 5 creadas con el broker parado, cuyo evento solo puede salir después. Las 10 llegan a `CONFIRMED` con un solo efecto en cada servicio |
| Consumidor muere antes del ack | `ConsumerCrashChaosIT` | payment cobra, comitea y su canal se cierra sin ack. La reentrega llega marcada `redelivered` y la descarta `processed_message`: un duplicado en la métrica, un cobro |
| Postgres caído | `PostgresOutageChaosIT` | publicación: eventos pendientes (creados con el broker parado) cuando cae la base, y se espera ver subir `hikaricp.connections.timeout` antes de levantarla. Consumo: cobros acumulados en la cola con payment en pausa; payment consume con la base caída y se espera a ver el fallo `transient` antes de levantarla |
| Duplicado a mano | `DuplicateMessageChaosIT` | el `inventory.reserved.v1` real del outbox de inventario, 20 veces con su `message_id`: 20 duplicados en payment y 20 en la saga, un cobro |
| Mensaje envenenado | `PoisonMessageChaosIT` | un JSON cortado con tipo `inventory.reserved.v1` llega a dos DLQ con `x-retry-count=0`, la causa raíz de Jackson y ningún reintento en las métricas. Después, una orden normal pasa |
| Saga estancada | `StalledSagaChaosIT` | payment apagado, la orden se envejece con SQL (como `SagaTimeoutIT`) y la cancela el job real. Al volver, payment procesa la reserva y el vencimiento: no queda ningún cobro sin devolver, gane quien gane el cerrojo |

- **Límites (ADR-018).** Cerrar un contexto es un apagado ordenado, no un `kill -9`. El interceptor cierra un canal, no el proceso. "Postgres caído" es una caída global (ADR-007). El escenario con `docker kill` de un servicio de verdad espera a las imágenes de la 4.6. *(Las imágenes llegaron con la 4.6, ADR-024; el escenario sigue pendiente.)*

### 7.4 Cobertura

JaCoCo con umbrales **por módulo**, no globales:

- paquete `domain`: ≥ 85 % de líneas → el build falla si baja.
- `common-messaging`: ≥ 80 %.
- global: ≥ 70 %, informativo.

No se persigue el 100 %: la configuración de Spring y los DTOs no aportan valor cubiertos.

**Cómo quedó al cerrar el repositorio (decidido el 2026-12-24).** Los umbrales no se configuraron.
JaCoCo genera el informe en cada `./gradlew build`, pero ningún fallo depende de él, y el job
`coverage` de §9 queda fuera de alcance. En el último build, el paquete `domain` superaba de sobra el
85 % que se pedía:

| Servicio | Líneas de `domain` cubiertas |
|---|---|
| order | 96,6 % (115/119) |
| inventory | 97,1 % (132/136) |
| payment | 95,8 % (91/95) |
| notification | 100 % (40/40) |

Nada impide que esas cifras bajen.

### 7.5 Carga (RNF-05, RNF-06)

**Cómo quedó en la 4.5 (ADR-023).**

- **El escenario.** `tools/k6/create-orders.js` corre en k6 2.4.0 dentro del compose, con el perfil
  `load`. Va en modelo abierto: 1 min de calentamiento y 10 min a 500 órdenes/min. Una de cada 20
  órdenes lleva `.13` y pasa por la compensación. Todas piden `SKU-LOAD`.
- **Cuándo falla.** En la fase sostenida, con un p95 del POST de 200 ms o más, más de un 1 % de
  errores o alguna orden que k6 no pudo lanzar a su hora. También si la saga no se pone al día: al
  terminar, `teardown()` espera a un scrape posterior al último POST y a que Prometheus cuente
  cerradas todas las órdenes creadas. Falla si eso tarda 30 s o más, o con cualquier `SAGA_TIMEOUT`,
  `OUT_OF_STOCK` o mensaje a la DLQ. El umbral de los 30 s lo añadió la revisión de la rama: sin él,
  una saga más lenta que la llegada pasaba en verde mientras ninguna orden llegara a vencer.
- **El lanzador.** `tools/k6/run.sh <etiqueta>` no lanza k6 si queda alguna orden abierta en
  `order_db`. Antes de cada corrida repone el stock de `SKU-LOAD` y deja el resumen en
  `tools/k6/results/`, ignorado por git. La precondición iba a ser de contadores de Prometheus: la
  primera prueba de humo vio una orden anterior al arranque que el timeout venció durante la
  corrida, y los contadores no la cuentan como creada.
- **Los resultados** están en `docs/carga-k6.md`. Con el trazado al 100 %, el p95 del POST fue de
  12,7 ms, sin errores ni órdenes sin lanzar, y las 5249 órdenes estaban cerradas como mucho 6 s
  después del último POST. Con el trazado al 0 %, el p95 del POST fue de 12,6 ms. El trazado no pesa
  en el POST, pero añade unos 65 ms a la saga confirmada: media de 0,465 s frente a 0,400 s.
- **Lo que se comprobó que falla.**
  - Con payment-service parado a mitad de corrida, k6 sale con 99.
  - Con una saga más lenta que la llegada (payment-service con un consumidor y 1,5 s por cobro), sale
    con 99 por el umbral de cierre (70 s).
  - Con órdenes abiertas, `run.sh` sale con 3 sin lanzar k6.
- **Las variables de las pruebas de humo** llevan el prefijo `ORDERFLOW_LOAD_`, y `setup()` escribe la
  configuración efectiva al principio del resumen. Así un `RATE` que el shell tuviera para otra cosa
  no cambia la corrida.
- **Límites.** No corre en CI: dura unos 12 min y los servicios no tienen imagen hasta la 4.6. Los
  números son de un portátil. La mezcla no ejercita reintentos ni el circuit breaker. *(Desde la
  4.6, los servicios corren en el compose y k6 llega a order-service por su nombre. Las cifras de
  `docs/carga-k6.md` se midieron con los servicios en el host.)*

### 7.6 Demo contra las imágenes (4.6)

**Cómo quedó en la 4.6 (ADR-024).**

- **Las imágenes.** Un `Dockerfile` en la raíz sirve para los cuatro servicios.
  - Su etapa de build (`eclipse-temurin:21-jdk`) corre `gradlew bootJar` con la caché de Gradle
    montada por BuildKit y extrae cada jar por capas (`-Djarmode=tools extract --layers`). No
    depende del servicio, así que las cuatro imágenes la comparten.
  - La final es `eclipse-temurin:21-jre-alpine`, corre sin root y con `-XX:MaxRAMPercentage=75`.
  - Medido en esta máquina: 114 s en frío (94 s de Gradle). Tras cambiar código, 93 s con la caché
    de Gradle caliente: se recompilan los cuatro. Pesan entre 359 y 416 MB.
- **El compose** construye y arranca los servicios en el `up` por defecto.
  - Cada servicio tiene healthcheck sobre `/actuator/health` y `mem_limit: 768m`. Usaron de 195 a
    324 MiB durante la demo, y como mucho de 244 a 360 MiB en una corrida completa de k6 contra los
    contenedores.
  - Solo order-service publica puerto, el 8181. Prometheus raspa los cuatro y k6 llega a
    order-service por su nombre en la red del compose.
  - `pull_policy: never`: `up` construye las imágenes que faltan sin intentar descargarlas. Tras
    cambiar código hay que hacer `up --build`.
  - No se usa `pull_policy: build` porque cada construcción lleva una atestación con fecha. La
    imagen cambiaría de id aunque saliera entera de la caché, y el compose recrearía los cuatro
    contenedores en cada `up`, incluso con `provenance: false` y `SOURCE_DATE_EPOCH`.
  - Para arrancar un servicio desde el IDE hay que parar antes su contenedor.
- **`tools/demo/demo.sh`** levanta la pila con `up -d --wait` y corre cuatro flujos. Cada uno tiene
  un plazo y comprueba su desenlace. La corrida entera tarda unos 21 s.
  - Todas las órdenes piden `SKU-DEMO`, que el preflight repone a 1000 unidades, como `run.sh` con
    `SKU-LOAD`. La primera versión usaba los SKU sembrados por Flyway: cada corrida gastaba stock, y
    hacia la 50.ª el flujo del broker acababa `OUT_OF_STOCK`. Lo encontró la revisión de la rama.
  - Una orden que llega a un estado final distinto del esperado falla al momento, con el motivo del
    timeline, en vez de agotar el plazo.
  - Corre en Git Bash y en Linux. En macOS, el `date` de BSD no entiende `%N` y los tiempos se
    cuentan en segundos.

| Flujo | Lo que comprueba |
|---|---|
| Feliz | `CONFIRMED` en < 30 s; el POST repetido con la misma `Idempotency-Key` devuelve la misma orden; 2 emails en Mailpit; enlace a la traza en Jaeger |
| Tarjeta rechazada (`19.13`) | `CANCELLED` con `payment.failed.v1`, `inventory.released.v1` y `CARD_DECLINED` en el timeline; el stock de `SKU-DEMO` queda igual que antes |
| Mensaje envenenado | un `inventory.reserved.v1` con el JSON cortado, publicado por la API de management, llega a las dos DLQ con `deathReason=permanent`, `x-retry-count=0` y la causa raíz de Jackson |
| Broker parado | con RabbitMQ parado, el POST da 201 y el evento queda pendiente en `outbox_event`, contado por `orderflow_outbox_pending`; al volver el broker, `CONFIRMED` sin intervención |

- **Cuándo falla.** Sale con 1 si un flujo no llega a su desenlace, y con 2 si la pila no levanta.
  Se comprobó que falla:
  - con payment-service en pausa: ✗ en el feliz (`INVENTORY_RESERVED`) y en el del veneno;
  - con inventory-service en pausa: ✗ en el feliz y en el del rechazo (`PENDING`);
  - con un contenedor en pausa y el `up` normal: sale con 2.

  Para pausar un servicio sin que el `up` lo toque está `ORDERFLOW_DEMO_SKIP_UP=1`. Si el flujo del
  broker falla o se interrumpe con Ctrl-C, un `trap` arranca RabbitMQ antes de salir.
- **Lo que se vio al probarla.** En la red del compose, un broker parado no rechaza la conexión. El
  publicador del outbox se queda esperando a conectar hasta el timeout del cliente, 60 s por defecto
  porque no hay `spring.rabbitmq.connection-timeout`, y la fila no suma intentos mientras tanto. El
  evento no se pierde, pero ese hilo no publica nada durante ese tiempo. Por eso el flujo comprueba la
  métrica de pendientes y no los intentos. Fijar el timeout queda para otra tarea.
- **Límites.** No corre en CI, por los minutos de construir las imágenes: el smoke test de RNF-11
  sigue pendiente. Cada corrida deja un mensaje envenenado en dos DLQ. La alerta
  `DeadLetterQueueBacklog` salta a partir de la 11.ª corrida, hasta un `docker compose down -v`.
  La demo para el broker unos segundos: no se corre con k6 en marcha.

---

## 8. Observabilidad

### 8.1 Traza distribuida (RNF-07) — el "wow" del proyecto

Objetivo: **un solo `traceId` que atraviesa HTTP → outbox → RabbitMQ → los 4 servicios**, visible en una sola traza de Jaeger. Captura de pantalla al README.

Piezas:

1. Micrometer Tracing + bridge OTel, exportador OTLP a Jaeger.
2. `spring.rabbitmq.template.observation-enabled: true` y `listener.observation-enabled: true` → Spring AMQP instrumenta productor y consumidor e inyecta/extrae `traceparent` en los headers del mensaje.
3. **El eslabón difícil, y por eso el que más vale explicar:** el outbox rompe la traza, porque quien publica es un job posterior en otro hilo. Solución: al escribir la fila se guarda el `traceparent` actual en `headers`; al publicar, el publicador **extrae** ese contexto y lo usa como padre del span de publicación. Sin esto se ven dos trazas desconectadas y la demo pierde la mitad de su gracia.
4. `correlationid` como atributo del span → se puede buscar la saga completa en Jaeger por id de orden.

**Cómo quedó en la 4.1 (ADR-019).**

- **Las piezas 1, 2 y 4.** Los cuatro servicios llevan `micrometer-tracing-bridge-otel` y `opentelemetry-exporter-otlp`, solo en ejecución. El exportador manda con el cliente HTTP del JDK y no con OkHttp, que traería `kotlin-stdlib` (ADR-014). Los tres de la saga tienen `observation-enabled` en el template y en el listener. Muestrean el 100 % (`ORDERFLOW_TRACING_SAMPLING`) y exportan por OTLP/HTTP al Jaeger del compose (`ORDERFLOW_OTLP_TRACING_ENDPOINT`). `notification-service` lleva solo la parte de trazado: el bloque de RabbitMQ llega con la 4.4. *(Llegó con ella, ADR-022.)*
- **El portador.** Entre servicios, el contexto viaja en el header `traceparent` que escribe Spring AMQP, no en el campo del sobre. Las copias de retry, DLQ y replay conservan los headers, así que cada reintento es otro span de consumo colgado del mismo envío.
- **La correlación.** Un `ObservationFilter` de `common-messaging` (`CorrelationIdObservationFilter`) pone `orderflow.correlation_id` en los spans de envío y de consumo, leído del header `correlationid`.
- **La prueba.** `TracePropagationIT` (e2e-tests) comprueba que cada consumo del flujo feliz es hijo del envío de su mensaje, en los tres servicios. El harness apaga el envío OTLP, guarda los spans en memoria (`TrazasEnMemoria`) y fija el muestreo al 100 %. Los IT de cada servicio siguen sin trazado, que es lo que hace Boot en un `@SpringBootTest`.
- **Límite hasta la 4.2.** El publicador del outbox no tiene span abierto, así que cada envío empieza una traza: una orden confirmada son la traza del POST y una por evento publicado, unidas solo por la correlación. Además, el `traceparent` que guarda `outbox_event.headers` se pisa al publicar. La 4.2 lo tiene que restaurar como padre del span de envío.

**Cómo quedó en la 4.2 (ADR-020).**

- **La pieza 3.** `OutboxAppender` guarda en `outbox_event.headers` el contexto del span activo con el `Propagator` de Micrometer: el del POST, el del consumo que produjo el evento o el del job de timeout. `OutboxPublisher` abre por cada fila un span `outbox publish <event_type>` con ese contexto como padre, y lo deja activo durante el envío y el publisher confirm. El span de envío de Spring AMQP cuelga de él. Una orden confirmada es una sola traza de 13 spans con raíz en `POST /api/v1/orders`.
- **El tramo del outbox se ve.** El span cubre el confirm: si no llega, sale en rojo, y cada reintento es otro span bajo el mismo padre. Lleva `orderflow.correlation_id`, el id de la fila, el tipo de evento y el número de intento.
- **Lo que no cambia.** Ni código ni configuración en los servicios: todo está en `common-messaging`, que expone la API de `micrometer-tracing`. Con el trazado apagado (los IT de cada servicio) Boot sigue dando el tracer, pero su propagador no escribe nada: no se guarda contexto. Los headers de traza guardados no se copian al mensaje: el `traceparent` del mensaje lo sigue escribiendo Spring AMQP. El campo `traceparent` del sobre no se usa para trazar y se decide en ADR-008. *(Se quitó en la 4.9: ADR-008.)*
- **La traza nunca impide escribir ni publicar.** Si leer el contexto o abrir el span falla, la fila se guarda sin contexto o el span empieza una traza, con un WARN. Una fila con headers corruptos falla como cualquier otra, con backoff, sin deshacer el lote.
- **La prueba.** `OutboxTracePropagationIT` (common-messaging) usa un tracer de OpenTelemetry real y la instrumentación de Spring AMQP. Comprueba el padre del span del outbox y del envío; la raíz cuando la fila no trae contexto o lo trae ilegible, aunque el hilo tenga otro span activo; el error y el reintento cuando el confirm no llega; que una fila con headers `null` no deshace el lote, y que el contexto guardado no se copia al mensaje. `TracePropagationIT` (e2e) comprueba además que la saga es una sola traza con raíz en el POST, y qué span cuelga de cuál en cada salto.
- **Límites.** Una saga que vence es dos trazas: `order.timed_out` cuelga del job de timeout y no del POST, y un barrido mete en esa traza todas las órdenes que vence. El span del outbox empieza cuando su padre ya terminó. Una caída larga del broker deja una traza igual de larga.

### 8.2 Métricas (RNF-08)

| Métrica | Tipo | Etiquetas |
|---|---|---|
| `orderflow.orders` (órdenes creadas; antes `orderflow.orders.created`, ver abajo) | counter | — |
| `orderflow.orders.terminal` | counter | `status`, `reason` |
| `orderflow.saga.duration` | timer | `outcome` |
| `orderflow.outbox.pending` | gauge | `service` |
| `orderflow.outbox.lag.seconds` | gauge | `service` |
| `orderflow.messages.processed` | counter | `consumer`, `result` (ok/duplicate/retry/dlq) |
| `orderflow.messages.failures` | counter | `consumer`, `kind` (transient/permanent) |
| `orderflow.messages.retry` | counter | `consumer`, `tier` |
| `rabbitmq_queue_messages_ready` | del plugin `rabbitmq_prometheus` | `queue` |
| estado del circuit breaker | de Resilience4j | `name` |

Dashboard de Grafana **versionado en el repo** (`infra/grafana/provisioning/dashboards/orderflow.json`), con 6 paneles: throughput de órdenes, duración de saga p50/p95, profundidad de colas, lag del outbox, reintentos por escalón, tamaño de la DLQ. En la 4.3 se añade un séptimo, el estado del circuit breaker del gateway, que pedía §5.3. Regla de alerta: DLQ > 10 mensajes durante 1 min.

**Cómo quedó en la 4.3 (ADR-021).**

- **El camino.** Prometheus raspa `/actuator/prometheus` de order (8181), inventory (8182) y payment
  (8183), y `/metrics/per-object` de RabbitMQ, que es el único endpoint del plugin con la etiqueta
  `queue`. inventory y payment añaden `spring-boot-starter-web` solo para servir actuator. Todas las
  métricas llevan `service` como etiqueta común (`management.metrics.tags.service`).
  notification-service se queda fuera hasta la 4.4. *(Entró con ella, en el 8184.)*
- **Las métricas de negocio cuentan lo que comitea.** `SagaMetrics` es un puerto de `application/`.
  Su adaptador (`MicrometerSagaMetrics`) registra en el `afterCommit`, porque una orden revertida no
  existió y un contador no se deshace. `orders.terminal` lleva el motivo con el que sale
  `order.cancelled.v1` (`none` si se confirmó). Una orden que vence desde `INVENTORY_RESERVED` cuenta
  al volver el stock, no al vencer. `saga.duration` publica el histograma para el p95.
- **El contador de creadas se llama `orderflow.orders`**, no `orderflow.orders.created`. `_created`
  es un sufijo reservado de OpenMetrics y el cliente de Prometheus lo quita: el panel habría buscado
  `orderflow_orders_created_total` y Prometheus solo tendría `orderflow_orders_total`. Lo detectó
  `MetricsContractIT` en su primera ejecución.
- **El outbox se muestrea.** `OutboxMetrics` (common-messaging) consulta `outbox_event` cada 5 s en
  un hilo propio, y los gauges leen la última muestra. El lag es la antigüedad del evento más viejo
  sin publicar. Si la consulta falla, o la última muestra tiene más de tres intervalos (la consulta
  sigue colgada esperando conexión o un lock), los gauges valen `NaN`, sin bloquear el scrape. Se
  activa en todo servicio con outbox y `MeterRegistry`.
- **`messages.processed` completa sus cuatro desenlaces.** `ok` y `duplicate` los cuenta el
  `IdempotentHandler`; `retry` y `dlq`, el `ManualAckDispatcher`.
- **Las series conocidas existen a cero.** Sin un 0 anterior, `rate()` no ve el primer suceso de
  una serie con etiquetas, y los paneles de cierres, duración y reintentos salían vacíos. Se
  registran a cero los cierres que permiten los contratos (`CONFIRMED/none` y `CANCELLED` con cada
  motivo), los dos timers de la saga y, con el primer mensaje de cada consumidor, sus desenlaces,
  sus fallos y sus escalones de retry. Cada listener registra su consumidor al construirse; el
  dispatcher lo repite con cada mensaje por si uno lo olvida, sin dejar que un fallo ahí impida el
  ack.
- **La alerta.** `DeadLetterQueueBacklog` (`infra/prometheus/rules/`) es una regla de Prometheus, por
  DLQ, sobre `ready + unacked`, para que un peek no reinicie el `for: 1m`. No hay Alertmanager: se ve
  en `localhost:9090/alerts`.
- **El compose** suma `prom/prometheus:v3.17.0` (9090) y `grafana/grafana:13.4.1` (3000). Grafana
  abre el dashboard como página de inicio, con acceso anónimo de solo lectura. Los servicios se
  raspan en `host.docker.internal` mientras no estén en el compose (4.6). Un cambio en el JSON del
  dashboard no se vio en caliente (Docker Desktop en Windows, más de 9 min): se aplica con
  `docker compose -f infra/docker-compose.yml restart grafana`. *(Desde la 4.6 los servicios están en
  el compose y se raspan por su nombre, ADR-024.)*
- **Las pruebas.**
  - `SagaMetricsIT` (order-service): creación, confirmación, cancelación con motivo y timeout desde
    los dos estados vigilados. Un cierre o una creación en una transacción revertida no cuentan.
    `MicrometerSagaMetricsTest`: las series que existen a cero desde el arranque.
  - `ManualAckDispatcherTest` y `RetrySchedulerTest` (common-messaging): `retry` y `dlq` por cada
    camino de fallo, y las series de cada consumidor registradas a cero una sola vez.
  - `OutboxMetricsIT` y `OutboxMetricsTest` (common-messaging): pendientes y lag contra Postgres, y
    `NaN` cuando la base falla.
  - `PrometheusRulesIT` (e2e-tests): `promtool test rules` con 5 casos (dispara a 11 durante 1 min, no
    a 10, no si baja antes, cuenta los unacked de un peek, ignora colas de trabajo y escalones) y
    `promtool check config`, con la imagen del compose.
  - `MetricsContractIT` (e2e-tests): cada métrica del dashboard y de la alerta existe en el scrape
    real de los tres servicios o del broker, y todas las propias llevan su `service`. El scrape va
    por HTTP: el e2e arranca inventory y payment con servidor web, como en producción. Los gauges
    del outbox tienen que tener valor, no solo nombre.

---

## 9. CI/CD y calidad

`.github/workflows/ci.yml` — jobs:

| Job | Contenido | Bloquea el merge |
|---|---|---|
| `lint` | `./gradlew spotlessCheck` | sí |
| `build-test` | `./gradlew build` (unitarios + slice + integración con Testcontainers) | sí |
| `chaos` | `./gradlew chaosTest`, detrás de `build-test` para no gastar minutos si ya falla (desde la 3.8) | sí (es la razón de ser del repo) |
| `gitleaks` | escaneo de secretos | sí *(fuera de alcance)* |
| `coverage` | `jacocoTestCoverageVerification` + comentario en el PR | sí *(fuera de alcance)* |

Extras: caché de Gradle con `gradle/actions/setup-gradle`, badges de build y cobertura en el README, `dependabot.yml`.

**Cómo quedó al cerrar el repositorio (decidido el 2026-12-24).** CI corre `lint`, `build-test` y
`chaos`. `gitleaks` y `coverage` quedan fuera de alcance:

- **Secretos.** Las credenciales van por variables de entorno (invariante 9), sin escaneo
  automático que lo compruebe.
- **Cobertura.** Se informa, pero no se exige (§7.4).
- **Badges.** El README lleva solo el de CI.

El README lo cuenta en *Limitaciones conocidas y próximos pasos*.

**Flujo de trabajo (aunque trabajes solo):** rama por tarea (`feat/outbox-publisher`), commits convencionales (`feat:`, `fix:`, `test:`, `docs:`, `chore:`, `refactor:`), PR contra `main`, CI verde, *squash merge*. Quien revise tu portafolio mira el historial de PRs: es evidencia de proceso.

### 9.1 Protección de `main` sin plan de pago (decidido el 2026-08-22)

El repo es **privado con plan Free**: no hay *protected branches* ni *rulesets*. Y aunque los
hubiera, `require approvals: 1` sería inservible, porque
[GitHub no permite aprobar tu propio PR](https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/reviewing-changes-in-pull-requests/approving-a-pull-request-with-required-reviews).
En un proyecto de una sola persona, el revisor **es el CI**, no una persona.

La regla se aplica entonces en local, en dos capas:

| Capa | Pieza | Qué bloquea |
|---|---|---|
| git | `tools/git-hooks/pre-push` | cualquier push a `main` y el borrado de la rama, antes de salir de la máquina. Escape explícito: `ALLOW_MAIN_PUSH=1` |
| agente | regla en `.claude/hooks/guard-bash.mjs` | que Claude proponga un `git push … main` |

Activación (una vez): `git config core.hooksPath tools/git-hooks`.
Pruebas de los hooks: `node tools/hook-tests/run.mjs`.

**Dos formas de que esta protección no se aplique, descubiertas probándola:**

1. **Si no hay nada que empujar, git no llama al hook.** `git push origin main` con la rama al día
   responde `Everything up-to-date` y termina antes de ejecutar `pre-push`. Un push que no bloquea
   no prueba que el hook falle: puede que ni se haya invocado. Por eso el hook registra cada
   invocación en `.claude/hooks.log`, que es lo que distingue "permitió" de "no corrió".
2. **Un hook versionado desaparece al cambiar a una rama que no lo contiene.** Con
   `core.hooksPath` apuntando a `tools/git-hooks/`, si haces `checkout` a una rama donde ese
   directorio no existe, no hay hook. Mientras el Sprint 0 no esté mergeado, `main` **no** tiene el
   archivo y es justo la rama que se quiere proteger. Se cierra al mergear el PR: desde entonces
   toda rama desciende de un `main` que ya lo contiene.

**Prueba segura, sin tocar el remoto:**

```bash
git push --dry-run origin HEAD:main    # debe salir "pre-push: BLOQUEADO"
```

`--dry-run` sí ejecuta `pre-push`, y no modifica nada aunque el hook dejara pasar.

**Cuando el repo se haga público** (Sprint 4, al publicar el portafolio) se activa la protección
real de GitHub, que en repos públicos es gratis, con esta configuración:
*Require a pull request before merging* con **0 aprobaciones**, *Require status checks to pass*
(los jobs de CI de la tarea 1.9) y *Require linear history*. Ahí el CI pasa a ser el guardián y los
hooks locales quedan como segunda red.

**Dato de coste que pesa en cuándo hacerlo público:** GitHub Actions es
[gratis e ilimitado en repos públicos](https://docs.github.com/en/billing/concepts/product-billing/github-actions),
y en privados el plan Free da **2.000 minutos/mes**. El CI de este proyecto levanta Postgres y
RabbitMQ con Testcontainers y corre tests de caos, así que consume minutos rápido. Si el presupuesto
aprieta, la salida es hacer público el repo antes de lo previsto, no recortar el CI.

**Despliegue — decisión de alcance:** 4 servicios + RabbitMQ + Postgres no caben cómodamente en un free tier, y OrderFlow no necesita URL pública (a diferencia de Reservo, que sí). Se entrega en su lugar: `docker compose up` de un comando, `tools/demo/demo.sh`, un GIF de la terminal y el video de Jaeger. Se documenta la decisión y el coste estimado si se quisiera desplegar (~5–10 USD/mes en Fly.io). Ahorra ~6 h que se invierten en observabilidad, que luce mucho más.

---

## 10. Backlog por sprint

Cada tarea lleva estimación. Al cierre de cada sprint: PR mergeado, CI verde, ADR escrito, README actualizado.

### Sprint 0 · Preparación (~5 h) — semana 1, día 1

| # | Tarea | h |
|---|---|---|
| 0.1 | Docker Desktop arrancado y verificado (`docker run --rm hello-world`) | 0.3 |
| 0.2 | Repo en GitHub, `main` protegida, `.gitignore`, `.editorconfig`, `.gitattributes` (`* text=auto eol=lf`) | 0.5 |
| 0.3 | Esqueleto Gradle: `settings.gradle.kts`, plugin de convención, `libs.versions.toml`, wrapper. Fijar versión de Boot (§1.1) | 1.5 |
| 0.4 | `CLAUDE.md` + `.claude/settings.json` + 2 hooks (ver `docs/AGENTS.md`) | 1.5 |
| 0.5 | Plantilla de ADR y `ADR-000` (versión de Spring Boot) | 0.5 |
| 0.6 | Plantilla de PR y de issue, `dependabot.yml` | 0.7 |

**DoD:** `./gradlew build` verde en un proyecto vacío y agente configurado.

> El workflow de CI **no** entra en el Sprint 0: es la tarea 1.9. Decidido el 2026-08-22 para no
> mezclar la instalación de la herramienta con la del pipeline. Consecuencia asumida: hasta 1.9,
> el checkbox "CI verde" de la plantilla de PR y el ecosistema `github-actions` de `dependabot.yml`
> no tienen nada que validar.

---

### Sprint 1 · Monorepo, contratos y publicación confiable (~16 h) — semanas 1–1.5

| # | Tarea | h | Cubre |
|---|---|---|---|
| 1.1 | `docker-compose.yml`: Postgres 17 (+ script de 4 BD), RabbitMQ 4.3 management, Jaeger. Healthchecks en todos | 2 | RNF-11 |
| 1.2 | `common-events`: sobre CloudEvents (record + serialización Jackson), DTOs de los 8 eventos, generador de ULID | 2.5 | RNF-09 |
| 1.3 | `contracts/*.json` (JSON Schema) + `ContractComplianceTest` | 1.5 | RNF-09 |
| 1.4 | `order-service`: dominio (`Order`, `OrderStatus`, transiciones), Flyway V1, JPA, `POST /orders`, `GET /orders/{id}` | 3.5 | RF-01 |
| 1.5 | `Idempotency-Key` en el POST (tabla + filtro: misma clave → misma respuesta, no una segunda orden) | 1.5 | RF-06 |
| 1.6 | `common-messaging`: `OutboxAppender` + `OutboxPublisher` con `FOR UPDATE SKIP LOCKED` + publisher confirms | 2.5 | RF-02, RF-03 |
| 1.7 | Topología de RabbitMQ declarada en código (`Declarables`) | 1 | — |
| 1.8 | `common-testing` + `OutboxAtomicityIT` (orden y evento atómicos) | 1.5 | RNF-01, RNF-10 |
| 1.9 | CI: jobs `lint` y `build-test` | 0.5 | — |
| 1.10 | `ADR-001` RabbitMQ vs Kafka · `ADR-002` outbox y `SKIP LOCKED` · `ADR-007` una BD por servicio | 1 | — |

**Entregable:** `POST /orders` crea la orden y el evento sale al broker con garantía transaccional, más el test que lo prueba.
**Riesgo:** sobre-diseñar el sobre CloudEvents. Regla: si no lo consume nadie todavía, no lo añadas.

---

### Sprint 2 · Consumidores, idempotencia y flujo feliz (~17 h) — semanas 1.5–3

| # | Tarea | h | Cubre |
|---|---|---|---|
| 2.1 | `common-messaging`: `IdempotentHandler` + tabla `processed_message` + métrica de duplicados | 2 | RF-06 |
| 2.2 | `inventory-service`: dominio de stock, Flyway, consumidor de `order.created.v1`, reserva, publicación vía outbox | 3.5 | RF-04 |
| 2.3 | `payment-service`: consumidor de `inventory.reserved.v1`, simulador de gateway con reglas deterministas por monto | 3 | RF-05 |
| 2.4 | `order-service`: consumidor `q.order.saga`, agregación de estado, `order_event_log`, `GET /orders/{id}/events` | 3 | RF-12 |
| 2.5 | Ack manual + prefetch + concurrencia en los 3 servicios; `default-requeue-rejected: false` | 1 | — |
| 2.6 | `DuplicateDeliveryIT`: 50 entregas → 1 efecto | 1.5 | RNF-02 |
| 2.7 | Test end-to-end del flujo feliz con Awaitility (`PENDING` → `CONFIRMED`) | 2 | RNF-03 |
| 2.8 | `ADR-003` estrategia de idempotencia | 1 | — |

**Entregable:** `docker compose up`, un POST, y la orden llega a `CONFIRMED` sola atravesando 3 servicios.
**Riesgo:** aquí aparecen los bugs de serialización y de *binding*. Reserva margen y usa la UI de management de RabbitMQ para ver dónde se atasca el mensaje.

---

### Sprint 3 · Fallos, reintentos, DLQ y compensación (~18 h) — semanas 3–4

| # | Tarea | h | Cubre |
|---|---|---|---|
| 3.1 | Clasificación de errores (`Transient` / `Permanent`) e integración en el interceptor · `ADR-010` | 2 | RF-07 |
| 3.2 | Escalones de retry (4 colas por cola de trabajo) + exchange de retorno; perfil de test con TTLs cortos; el timeout del gateway se reintenta en vez de emitir `payment.failed` (ADR-010) | 3 | RF-07 |
| 3.2b | La saga reintenta los eventos adelantados y solo ignora los tardíos (cambia §4.4). Hoy, si `inventory.reserved` se reintenta, `payment.succeeded` llega antes, se ignora y la orden queda cobrada sin confirmar. Antes de la 3.7 | 1 | RF-07, RF-12 |
| 3.3 | DLX + DLQ con headers de diagnóstico | 1.5 | RF-08 |
| 3.4 | Administración de DLQ: peek (API de management) y replay (`basicGet` + republicar) | 2.5 | RF-10 |
| 3.5 | Circuit breaker Resilience4j sobre el gateway + métrica de estado | 1.5 | — |
| 3.6 | Compensación: `payment.failed` → liberar stock → `order.cancelled`, idempotente | 2.5 | RF-09 |
| 3.7 | Timeout de saga con job programado (+ ShedLock) | 1.5 | RF-11 |
| 3.7b | Que una orden vencida no quede cobrada: `payment-service` consume `order.timed_out.v1`. Si ya cobró, reembolsa y emite `payment.refunded.v1`. Si todavía no, deja una lápida para no cobrar el `inventory.reserved.v1` que llegue después. Cobro y vencimiento se serializan con un cerrojo consultivo por orden (ADR-017) | 2.5 | RF-09, RF-11 |
| 3.8 | Suite de caos (§7.3), tag `chaos`, job de CI | 3 | RNF-01, RNF-04 |
| 3.9 | `ADR-004` coreografía vs orquestación · `ADR-005` topología de retry | 1 | — |

*Si vas ajustado de tiempo: 3.4 se queda solo en peek y 3.7 pasa a Sprint 4.*

**Entregable:** el sistema sobrevive a broker caído, gateway caído, mensajes duplicados y mensajes envenenados, y lo demuestra con tests.

---

### Sprint 4 · Observabilidad, carga y presentación (~13 h) — semanas 4–5

| # | Tarea | h | Cubre |
|---|---|---|---|
| 4.1 | OpenTelemetry en los 4 servicios + Jaeger; propagación por headers de mensaje | 2 | RNF-07 |
| 4.2 | **Continuidad de traza a través del outbox** (guardar y restaurar `traceparent`) | 1.5 | RNF-07 |
| 4.3 | Métricas de negocio + Prometheus + dashboard de Grafana versionado + alerta de DLQ | 2.5 | RNF-08 |
| 4.4 | `notification-service` (consumidor ligero + Mailpit, que sustituye a MailHog: ADR-022) — *primer candidato al recorte* | 1.5 | RF-13 |
| 4.5 | k6: 500 órdenes/min sostenidas, p95 del POST, resultados a `docs/` | 1.5 | RNF-05, RNF-06 |
| 4.6 | `tools/demo/demo.sh`: flujo feliz + 3 flujos de fallo, salida legible, **contra las imágenes reales** (es lo que el e2e en-JVM de 2.7 no cubre: el empaquetado) | 1.5 | — |
| 4.7 | README en inglés: gancho, problema, C4, diagramas de secuencia, tabla de garantías, "how I broke it", capturas, resultados | 2.5 | RNF-13 |
| 4.8 | Colección de Bruno/Postman versionada + video Loom de 3 min mostrando la traza en Jaeger | 1.5 | — |
| 4.9 | `ADR-006` semántica de entrega · `ADR-008` versionado de eventos | 1 | — |

**Entregable:** repo presentable con evidencia visual de trazado distribuido y de recuperación ante fallos.

### Sprint 5 · Front de prueba — *aprobado el 2026-12-24*

El diseño está en §15. Cada tarea es un PR.

| # | Tarea | Cubre |
|---|---|---|
| 5.1 | ADR-027 (cómo se sirve el front y qué puede tocar) + `GET /api/v1/stock` en inventory-service, solo lectura, con `StockControllerIT` | RF-14 |
| 5.2 | Contenedor `web` (nginx + HTML/JS) en el compose, con las vistas **Comprar** y **Mis órdenes**; la colección de Bruno corre también a través de él | RF-14 |
| 5.3 | Vista **Laboratorio**: duplicado, mensaje envenenado, DLQ y replay, circuit breaker, broker parado. README actualizado | RF-14 |

**Entregable:** con `docker compose up` y un navegador en `localhost:8180` se recorren todos los flujos de §15.3. Solo parar RabbitMQ pide un comando en la terminal.

---

## 11. Trazabilidad: requisito → sprint → prueba que lo demuestra

| ID | Sprint | Prueba / evidencia |
|---|---|---|
| RF-01 | S1 | `OrderControllerIT` |
| RF-02 | S1 | `OutboxAtomicityIT` |
| RF-03 | S1 | `OutboxPublisherConcurrencyTest` (2 publicadores, cero duplicados de trabajo) |
| RF-04 | S2 | `InventoryReservationIT` |
| RF-05 | S2 | `PaymentSimulatorIT` |
| RF-06 | S1/S2 | `IdempotencyKeyIT` + `DuplicateDeliveryIT` |
| RF-07 | S3 | `RetryTierIT` |
| RF-08 | S3 | `RetryAndDlqIT` (payment-service) + `DeadLetterIT` (common-messaging) + `PoisonMessageChaosIT` (e2e-tests, caos) |
| RF-09 | S3 | `CompensationIT` (e2e-tests) + `StockReleaseIT` (inventory-service) + `RefundOnTimeoutIT` (payment-service) |
| RF-10 | S3 | `DlqAdminIT` (order-service) + `DeadLetterReplayerTest` (common-messaging) |
| RF-11 | S3 | `SagaTimeoutIT` (order-service) + `StockReleaseIT` (inventory-service) + `RefundOnTimeoutIT` (payment-service) + `StalledSagaChaosIT` (e2e-tests, caos). Se llamaba `SagaTimeoutTest`; es un test de integración y sigue la convención `*IT` |
| RF-12 | S2 | `OrderTimelineIT` |
| RF-13 | S4 | `NotificationIT` (notification-service, contra Mailpit) + `HappyPathIT` y `CompensationIT` (e2e-tests) |
| RF-14 | S5 | front de prueba (§15): `StockControllerIT` (inventory-service) + colección de Bruno a través del proxy + lista de §15.3 recorrida a mano |
| RNF-01 | S1/S3 | `OutboxAtomicityIT` + caos: `BrokerRestartChaosIT`, `PostgresOutageChaosIT` |
| RNF-02 | S2/S3 | `DuplicateDeliveryIT` + caos: `ConsumerCrashChaosIT`, `DuplicateMessageChaosIT` |
| RNF-03 | S2/S3 | e2e con Awaitility (< 30 s) |
| RNF-04 | S3 | `BrokerRestartChaosIT`. Se llamaba `BrokerRestartChaosTest`; es un test de integración y sigue la convención `*IT` |
| RNF-05 | S4 | `tools/k6/create-orders.js` (umbrales de ritmo y de cierre de la saga) + `docs/carga-k6.md` |
| RNF-06 | S4 | `tools/k6/create-orders.js` (p95 del POST < 200 ms) + `docs/carga-k6.md` |
| RNF-07 | S4 | `TracePropagationIT` (e2e-tests) + `OutboxTracePropagationIT` (common-messaging) + captura de Jaeger en el README |
| RNF-08 | S4 | `SagaMetricsIT` (order-service) + `OutboxMetricsIT` (common-messaging) + `PrometheusRulesIT` y `MetricsContractIT` (e2e-tests) + JSON del dashboard + captura de Grafana |
| RNF-09 | S1/S4 | `ContractComplianceTest` + `EventCompatibilityTest` (las reglas de compatibilidad de ADR-008 atadas al mapper) |
| RNF-10 | S1–S3 | ausencia de H2 en el classpath: restricción `rejectAll()` sobre H2, HSQLDB y Derby en el plugin de convención (ADR-026). Se llamaba "test de arquitectura": no es un test, falla al resolver el classpath |
| RNF-11 | S1/S4 | `tools/demo/demo.sh` contra las imágenes del compose (4.6, en local). El job de CI que hace `docker compose up` + smoke test sigue pendiente |
| RNF-12 | S1 | un usuario de RabbitMQ por servicio, credenciales por variables de entorno |
| RNF-13 | S4 | `README.md` en inglés (4.7): problema, C4, secuencias, garantías, "how I broke it", capturas y resultados |

---

## 12. Riesgos y plan de recorte

| Riesgo | Probabilidad | Mitigación |
|---|---|---|
| Los escalones de retry consumen más de lo estimado | Alta | Empezar con 2 escalones (5 s, 30 s); añadir los otros dos solo si sobra tiempo |
| Docker Desktop lento en Windows → suite de tests eterna | Alta | `reuse.enable=true`, contenedores `static`, caos solo en CI |
| La continuidad de traza por el outbox se atasca | Media | Está aislada en 4.2: si no sale en 2 h, se documenta como limitación conocida y se publica la traza en dos partes |
| Sobre-ingeniería del sobre CloudEvents / versionado | Media | Solo `.v1` de todo; el mecanismo de `.v2` se documenta pero no se implementa |
| 4 servicios en local no arrancan por RAM | Media | `notification-service` es opcional; límites de memoria en Compose |

**Orden de recorte, sin culpa** (del plan maestro): 1) `notification-service` se plega en `payment-service`; 2) replay de DLQ se queda en solo lectura; 3) k6 se reduce a un escenario; 4) ~~el frontend no existe y no debe existir~~ *(cambiado el 2026-12-24: se hace un front muy básico para enseñar el backend a quien no es técnico; el motivo está en §15.1. Sigue siendo lo primero que se recorta)*.

**Nunca se recorta:** outbox, idempotencia, retry+DLQ, compensación y la suite de caos. Son la razón de existir del repo.

---

## 13. Definición de terminado del repositorio

- [x] `docker compose up` levanta todo y `tools/demo/demo.sh` corre los 4 flujos (4.6)
- ~~CI verde con los 5 jobs, badges en el README~~ Fuera de alcance (decidido el 2026-12-24). CI
      corre tres jobs en verde: `lint`, `build-test` y `chaos`. `gitleaks` y `coverage` no se
      hicieron, y el README lleva solo el badge de CI (§9)
- [x] README que abre con el problema, no con el stack (4.7). Se escribió en inglés. Desde el
      2026-12-27 el de `main` está en español, y el de inglés se conserva en la rama `english`, que
      **no se mergea ni se borra**: el README enlaza a ella. No se actualiza sola
- ~~**Traducción a inglés de los ADRs y de las plantillas de PR/issue.**~~ Fuera de alcance
      (decidido el 2026-12-24).
      - **Lo que se decidió el 2026-08-22:** construir todo en español y traducir al final, en una
        sola pasada.
      - **Lo que se decidió al cerrar el repositorio:** no traducir. Los ADR y las plantillas se
        quedan en español.
      - **Lo que lo compensa:** la tabla de decisiones del README resume cada ADR en inglés
        (desde el 2026-12-27, en la rama `english`).
      - **Lo que no cambia:** `docs/PLAN.md` y `docs/AGENTS.md` siguen en español, como estaba
        previsto.
- [x] Diagrama C4 nivel 2 + 2 diagramas de secuencia en Mermaid (4.7)
- [x] Tabla explícita de garantías: *at-least-once*, idempotencia, consistencia eventual acotada, y **lo que el sistema NO garantiza** (4.7)
- [x] Sección "how I broke it": el commit con la implementación ingenua que sí duplica el efecto
      (4.7). Vive en la rama `how-i-broke-it/naive-consumer`, que **no se mergea ni se borra**: el
      README enlaza su commit. `DuplicateDeliveryIT`, sin tocar, falla ahí con 2 efectos en vez de 1.
      La sección suma cinco bugs reales del historial, con enlace a su arreglo
- [x] 9 ADRs en `docs/adr/` (4.9). Los nueve previstos, de ADR-000 a ADR-008, están escritos.
      ADR-006 (semántica de entrega) y ADR-008 (versionado) fueron los últimos. Por el camino
      salieron 18 más, y uno con el front (ADR-027): hoy hay 28
- [x] Capturas de Jaeger, Grafana y resultados de k6 (4.7)
- [x] Colección de Bruno/Postman versionada (4.8). Es de Bruno, en YAML de OpenCollection, en
      `tools/bruno/` (ADR-025): 24 requests con aserciones, que la CLI corre contra el compose sin la
      del replay de la DLQ, la única que modifica el broker. Las
      requests que esperan a la saga sondean la orden en su script previo, con 30 s de plazo. Solo
      cubre la API de order-service: el mensaje envenenado lo sigue publicando `demo.sh`
- [ ] Video Loom de 3 minutos
- [x] Front de prueba: los 11 flujos de §15.3 recorridos desde el navegador (5.1–5.3)
- [ ] Artículo técnico (dev.to o LinkedIn) sobre el outbox y la idempotencia
- [x] Cobertura de `domain` ≥ 85 %: entre el 95,8 % y el 100 % de líneas en el último build (§7.4).
      Se cumple, pero ningún umbral lo exige, porque el job `coverage` quedó fuera de alcance

---

## 14. Qué se reutiliza en los proyectos siguientes

| Pieza | Se reutiliza en |
|---|---|
| `common-messaging` (outbox + publicador) | Reservo, para notificaciones (Sprint 3 de Reservo) |
| Job programado con ShedLock | Reservo, expiración de holds |
| `AbstractIntegrationTest` con Testcontainers | los dos proyectos restantes |
| Plugin de convención de Gradle + CI | los dos proyectos restantes |
| Estructura hexagonal + ArchUnit | los dos proyectos restantes |
| Plantilla de ADR y de README | los dos proyectos restantes |

Construir bien estas piezas ahora es lo que hace que Reservo (el flagship) salga en menos horas y mejor.

---

## 15. Front de prueba (Sprint 5)

> **Estado:** aprobado y terminado el 2026-12-24: 5.1 (ADR-027 y `GET /api/v1/stock`), 5.2 (contenedor
> `web` con **Comprar** y **Mis órdenes**) y 5.3 (**Laboratorio**).

### 15.1 Motivo, objetivo y límites

**Por qué hay un front, si el plan decía que no.** El plan original lo excluía porque el front era un
proyecto aparte: este repositorio es de backend. Al terminarlo se vio que enseñarlo así tiene un
coste: para seguir una orden hay que leer respuestas JSON en una terminal y saltar entre cuatro
herramientas. Por eso se decidió, el 2026-12-24, añadir un front muy básico, para que los interesados
en el proyecto puedan ver el flujo como lo vería un usuario final, sin conocer la mensajería que hay
debajo. El producto sigue siendo el backend, y el front es solo la forma de mostrarlo.

Hasta ahora el sistema solo se ve por terminal, Bruno, Mailpit, Jaeger y Grafana. El front permite
probar todas las funcionalidades desde el navegador: comprar, seguir la orden y provocar los fallos.

**No es** un e-commerce, y §0 sigue vigente: sin usuarios, sin login, sin carrito persistente y sin
administración de catálogo. Tampoco sustituye a Grafana ni a Jaeger: enlaza con ellos.

### 15.2 Cómo se construye

**Un contenedor `web` con nginx**, que sirve archivos estáticos (`index.html`, `app.js`,
`laboratorio.js`, `styles.css`) y reenvía las llamadas a la red del compose. Puerto `127.0.0.1:8180`, configurable con
`ORDERFLOW_WEB_PORT`. HTML y JavaScript sin framework ni paso de build: no entra Node en el repo.

| Ruta del front | Destino | Para qué |
|---|---|---|
| `/api/v1/orders`, `/api/v1/admin/dlq` | order-service | órdenes, timeline, DLQ y replay |
| `/api/v1/stock` | inventory-service | stock disponible y reservado (**endpoint nuevo**) |
| `/mail/search` | API de Mailpit, solo lectura | emails de cada orden |
| `/metrics/query` | API de consultas de Prometheus, solo lectura | outbox pendiente, circuito, duplicados, colas |
| `POST /lab/publish` | API de management de RabbitMQ, solo publicar en `orderflow.events` | mensaje duplicado y envenenado |

Decisiones:

- **Un solo cambio en Java.** No hay forma de ver el stock por HTTP, y sin él la compensación no se
  ve. inventory-service ya tiene servidor web para actuator; se añade un `GET` que lee su propia
  base (invariante 5). El resto usa lo que existe.
- **Las credenciales de RabbitMQ no llegan al navegador.** Las añade nginx desde variables de
  entorno (invariante 9), y solo en la ruta de publicar. Esa ruta exige `Content-Type: application/json`,
  para que otra web abierta en el mismo navegador no pueda publicar.
- **"Mis órdenes" se guarda en el navegador** (`localStorage`). La API no lista órdenes y no se
  añade: nadie más lo necesita.
- **El front no para contenedores.** Haría falta darle el socket de Docker, que equivale a control
  total de la máquina. Para el flujo del broker parado muestra el comando y refleja lo que ocurre.
- **nginx resuelve los nombres en cada petición** (resolver de Docker): un servicio recreado cambia
  de IP y el proxy no debe quedarse con la antigua.
- **Sin autenticación**, igual que la administración de DLQ (ADR-013): solo escucha en 127.0.0.1.

**Alternativas** (el ADR-027 las desarrolla):

| Opción | A favor | En contra |
|---|---|---|
| **nginx aparte** (propuesta) | un solo origen, sin CORS, ningún servicio carga con el front | un contenedor más |
| Estáticos dentro de order-service | sin contenedor nuevo | order-service tendría que hacer de proxy hacia inventory, Mailpit, Prometheus y RabbitMQ |
| React + Vite | más cómodo si el front creciera | Node, dependencias y un build para tres pantallas |

### 15.3 Pantallas y flujos

```
┌ OrderFlow ──── [Comprar] [Mis órdenes] [Laboratorio] ──── Jaeger · Grafana · Mailpit ┐
│ Producto [SKU-001 ▾] 99 disponibles · 0 reservados     Cantidad [1]                  │
│ Precio   [25.00]                                                                     │
│ Pago     (•) Correcto ( ) Rechazado ( ) Sin fondos ( ) Pasarela inestable ( ) Caída  │
│          [ Comprar ]   [ Repetir la misma compra ]                                   │
├──────────────────────────────────────────────────────────────────────────────────────┤
│ Orden 3f2a…   Recibida ✓ → Stock reservado ✓ → Pagada ✓ → CONFIRMADA                 │
│ Eventos (timeline) · Emails (2) · Ver traza                                          │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

El tipo de pago rellena el precio que dispara cada regla del simulador (§5.3), y la pantalla lo dice.
El simulador mira el **total**: por eso los pagos que fallan ponen la cantidad a 1, y la página avisa del
resultado previsto si se cambia. Con ello, `web/public/app.js` es otro sitio que conoce esas reglas.
La orden se refresca sola hasta que llega a `CONFIRMED` o `CANCELLED`.

| # | Vista | Qué hace el usuario | Qué debe ver |
|---|---|---|---|
| 1 | Comprar | compra normal (`25.00`) | `CONFIRMED`, el stock baja, 2 emails, enlace a la traza |
| 2 | Comprar | pulsa "Repetir la misma compra" (misma `Idempotency-Key`) | el mismo id de orden; con el precio cambiado, error `422` |
| 3 | Comprar | tarjeta rechazada (`.13`) o sin fondos (`.77`) | `CANCELLED` con su motivo y el stock de vuelta |
| 4 | Comprar | pide 2 de `SKU-SCARCE`, que nunca tiene más de 1 | `CANCELLED` por `OUT_OF_STOCK` |
| 5 | Comprar | pasarela inestable (`.99`) o caída (`> 5000`) | reintentos y, a los 2-3 min, `CANCELLED` por `SAGA_TIMEOUT` con el stock de vuelta |
| 6 | Comprar | envía datos inválidos | el error de la API, legible |
| 7 | Mis órdenes | abre una orden anterior | estado, líneas, timeline completo y emails |
| 8 | Laboratorio | reenvía 20 veces un evento ya procesado de una orden | suben los duplicados descartados; la orden y el stock no cambian |
| 9 | Laboratorio | publica un JSON roto, mira las DLQ y pulsa "Reprocesar" | llega a dos DLQ sin reintentos, con su causa; al reprocesarlo vuelve a la DLQ, porque sigue roto |
| 10 | Laboratorio | lanza 20 órdenes con la pasarela caída | el circuito pasa a abierto y, a los 10 s, a semiabierto |
| 11 | Laboratorio | para RabbitMQ con el comando que se muestra, compra y lo arranca | la compra se acepta y queda `PENDING`, sube el outbox pendiente; al volver, `CONFIRMED` sola si la parada dura menos de 2 min |

**Lo que no se puede provocar desde el navegador:**

- **El reembolso** (`payment.refunded.v1`) exige que el cobro y el timeout se crucen. Lo cubre
  `RefundOnTimeoutIT`.
- **Un consumidor que muere entre el commit y el ack, y Postgres caído.** Los cubre la suite de caos
  (§7.3).
- **La carga.** Sigue en k6 (§7.5).

### 15.4 Pruebas

- **`StockControllerIT`** (inventory-service, Testcontainers): devuelve disponible y reservado, y
  refleja una reserva y su liberación.
- **El proxy**: un entorno `web` en Bruno, con `baseUrl` en `localhost:8180`, corre la colección
  existente a través de nginx (`actuatorUrl` sigue en el 8181: el proxy no expone el actuator). Falla si una ruta de la API está mal reenviada.
- **Las pantallas**: los 11 flujos de §15.3, a mano, antes de cerrar la 5.3. No hay tests de
  navegador: añadirían Playwright y Node para un front de prueba. Es un límite asumido.

### 15.5 Terminado cuando

- `docker compose -f infra/docker-compose.yml up -d --build --wait` levanta también el front.
- Los 11 flujos dan el resultado de la tabla.
- `./gradlew build` y `tools/demo/demo.sh` siguen en verde.
- ADR-027 escrito, y README y §6 actualizados con `web/`.
