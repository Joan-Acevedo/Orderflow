# ADR-011 — La saga reintenta los eventos adelantados y solo ignora los tardíos

- **Estado:** Aceptada
- **Fecha:** 2026-12-18
- **Contexto del sprint:** S3, tarea 3.2b de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-07, RF-12

## Contexto

`order-service` agrega el estado de la saga desde `q.order.saga`, enlazada a `inventory.#` y
`payment.#`. Hasta ahora `ApplySagaEventService` traducía cada evento solo a su estado de
**destino**. Si `estadoActual.canTransitionTo(destino)` era falso, registraba
`IGNORED_OUT_OF_ORDER` en `order_event_log` y hacía ack. Un evento adelantado y uno tardío
recibían el mismo trato.

Con los escalones de la 3.2 eso deja clientes cobrados:

- **El retry reordena.** Un fallo transitorio al procesar `inventory.reserved` lo manda a un
  escalón (5 s, 30 s, 2 min, 10 min). Mientras, `payment-service` lo consume de su propia cola,
  cobra y emite `payment.succeeded`. Llega con la orden en `PENDING` y se ignora. Cuando la reserva
  por fin se aplica, la orden queda en `INVENTORY_RESERVED`: cobrada y sin confirmar.
- **No hace falta un fallo.** Con `concurrency: 2` y `prefetch: 10`, dos eventos de la misma orden
  caen en consumidores distintos y el cerrojo pesimista los serializa en cualquier orden (ADR-001).
- **La 3.7 lo agravaría.** El timeout de saga compensaría esa orden: stock liberado y cliente
  cobrado. Por eso esta tarea va antes.

Al diseñarlo apareció un bug latente: `CANCELLED` tiene dos entradas, desde `PENDING` por
`inventory.reservation_failed` y desde `COMPENSATING` por `inventory.released`. Mirando solo el
destino, un `inventory.released` con la orden en `PENDING` la cancelaba, y un `reservation_failed`
con la orden en `COMPENSATING` también. Con el destino no se distingue adelantado de tardío.

La restricción de ADR-010 sigue en pie: `IdempotentHandler` solo revierte la marca de
`processed_message` si el efecto **lanza**.

## Decisión

Cada evento de la saga es, en el dominio, una transición concreta (`SagaTransition`: evento,
estado de origen, estado de destino). Al llegar, se compara el estado actual con el **origen**
usando la alcanzabilidad del grafo `ALLOWED` (`OrderStatus.precedes`):

| Clase     | Condición                                          | Qué se hace                                                                                                   |
|-----------|----------------------------------------------------|---------------------------------------------------------------------------------------------------------------|
| `ON_TIME` | estado actual = origen                             | Se aplica.                                                                                                    |
| `EARLY`   | el origen aún es alcanzable desde el estado actual | Lanza `EarlySagaEventException`, transitoria. Se revierten efecto y marca; el mensaje va al siguiente escalón. |
| `LATE`    | el origen ya no es alcanzable                      | `IGNORED_OUT_OF_ORDER` + ack, como antes.                                                                     |

`EARLY` tiene que **lanzar**: si devolviera, la marca comitearía y el reintento se descartaría
como duplicado. `IGNORED_OUT_OF_ORDER` conserva el nombre, ahora solo para tardíos, para no migrar
filas ni cambiar la API del timeline. Sustituye la regla de §4.4 que ignoraba toda transición
inválida.

Un adelantado cuyo predecesor nunca llega agota los escalones y acaba en la DLQ: visible y
reprocesable con el replay de la 3.4, en vez de ignorado sin rastro. El bucle siempre termina: el
evento se aplica, la orden se va por otra rama y el evento pasa a tardío, o se agotan los escalones.

## Alternativas consideradas

### A — Aparcar los adelantados en una tabla

Una `pending_saga_event` guarda el adelantado y lo reaplica cuando la orden avanza. Sin intentos
desperdiciados ni límite de tiempo. Se descarta porque son tabla y mecanismo nuevos, y un segundo
sitio donde un mensaje puede pudrirse sin alerta. La DLQ ya tiene métrica y alerta, y el retry de
la 3.2 ya existe y es idempotente.

### B — Agregado insensible al orden

La orden guarda hechos (reservado, pagado, fallido…) y deriva el estado: confirma cuando están
ambos. Es lo más robusto ante desorden. Se descarta porque reescribe la máquina de §4.4 y la
semántica del timeline, y vuelve ambiguo qué es "tardío". No cabe en una tarea de 1 h y cambiaría
el argumento del repo.

### C — Garantizar orden por orden en el broker

`x-single-active-consumer`, o un consistent-hash exchange por `orderId`. Se descarta porque no
resuelve el problema: el propio retry de la 3.2 reordena, porque una copia que espera en un escalón
vuelve detrás de eventos posteriores. Además los eventos vienen de productores distintos con outbox
`SKIP LOCKED` (ADR-002), que ya no garantiza orden.

### D — Seguir ignorando todo lo fuera de orden

Es el bug descrito en el contexto.

## Consecuencias

**Positivas**

- El desorden se cura solo dentro de la ventana de reintentos (12 min 35 s).
- Se arregla el bug de las dos entradas a `CANCELLED`: un `inventory.released` con la orden en
  `PENDING` es adelantado y espera; un `reservation_failed` con la orden en `COMPENSATING` es
  tardío y se ignora.
- La clasificación sale del mismo grafo `ALLOWED`, sin segunda tabla que mantener. Añadir un
  estado actualiza la clasificación sola.

**Negativas**

- **El adelantado gasta presupuesto de reintentos.** `x-retry-count` es compartido: si el mensaje
  tiene además un fallo transitorio de verdad, le quedan menos escalones.
- **Un pico de desorden parece un pico de errores.** El adelantado cuenta en
  `orderflow.messages.failures{kind=transient}` y en `orderflow.messages.retry{tier}` aunque no sea
  un fallo. Separarlo exige tocar `common-messaging`; queda fuera.
- **La confirmación tarda más en el caso desordenado:** como mínimo un escalón, 5 s en producción.
- **El timeline no registra los intentos adelantados.** Se revierten con la transacción:
  `order_event_log` guarda resultados, no intentos. Los aplazamientos solo se ven en métricas y logs.
- **Un predecesor lento manda el evento a la DLQ.** Si tarda más de 12 min 35 s, el adelantado
  acaba en la DLQ aunque luego hubiera podido aplicarse.
- **Un `payment.succeeded` tardío sobre una orden `CANCELLED` se ignora:** cliente cobrado y orden
  cancelada. Requiere reembolso, fuera de alcance. La 3.7 hará este caso habitual.

## Cuándo revisitar esta decisión

- **Cuando la métrica de reintentos de `order.saga` muestre adelantados que agotan escalones y
  llegan a la DLQ con frecuencia.**
- **Cuando la saga pase de 4 pasos, o aparezca una transición con dos orígenes para el mismo
  evento.** El timeout de la 3.7 la tiene (`PENDING` e `INVENTORY_RESERVED`), pero no llega por la
  cola.
- **Cuando se necesite reembolso automático de pagos tardíos.**

## Referencias

- `docs/PLAN.md` §4.4 (máquina de estados), §5.3 (reintentos, clasificación y DLQ)
- ADR-001 (sin orden garantizado por agregado en RabbitMQ)
- ADR-002 (outbox con `SKIP LOCKED`, sin orden entre productores)
- ADR-010 (clasificación de errores y rollback de la marca de `processed_message`)
