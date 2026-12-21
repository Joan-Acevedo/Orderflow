# ADR-015 — La liberación de stock es idempotente por el estado de la reserva y hereda el motivo del pago fallido

- **Estado:** Aceptada
- **Fecha:** 2026-12-21
- **Contexto del sprint:** S3, tarea 3.6 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-09 (compensación), RNF-03 (la saga termina en < 30 s)

## Contexto

`q.inventory.order-created` está enlazada a `payment.failed.v1` desde la tarea 1.7, pero hasta hoy
`inventory-service` lo descartaba con ack. El resultado es una orden que se queda en `COMPENSATING`
con el stock apartado: `order-service` ya sabe pasar de `COMPENSATING` a `CANCELLED` al recibir
`inventory.released.v1`, pero nadie lo emitía.

El plan fija la regla (§5.4): *liberar una reserva ya liberada es un no-op que hace ack*. Quedan
cuatro preguntas abiertas:

- **Qué hace idempotente la liberación más allá de `processed_message`.** La marca deduplica por
  `message_id`. Dos `payment.failed.v1` de la misma orden con ids distintos, o la misma entrega
  cuando la retención de 30 días ya purgó su marca, pasarían el filtro. Y la 3.7 traerá un segundo
  disparador de la liberación (el timeout de saga) que tendrá otro id seguro.
- **Qué pasa si no hay reserva.** Causalmente no puede ocurrir: `payment-service` solo cobra al
  recibir `inventory.reserved.v1`, que se escribe en el outbox en la misma transacción que la
  reserva. Si ocurre, es un bug o una manipulación manual.
- **Qué motivo lleva la cancelación.** `order-service` ya copia el `reason` de
  `inventory.released.v1` a `order.cancelled.v1`. Si inventario pone un motivo genérico, la orden
  cancelada no dice si la tarjeta fue rechazada o faltaban fondos.
- **Concurrencia.** Dos liberaciones de la misma orden en hilos distintos leerían las dos
  `RESERVED` y devolverían el stock dos veces.

## Decisión

La segunda capa de idempotencia es **el estado de la reserva**. Se carga con `SELECT … FOR
UPDATE`. Si ya está `RELEASED`, se hace ack sin efecto y **sin reemitir** `inventory.released.v1`:
el primero salió por el outbox en la misma transacción que la liberación. Si no, se bloquea el stock
en orden de SKU (como al reservar), se pasa `reserved → available`, la reserva queda `RELEASED` con
`released_at` y el evento va al outbox. Todo en una sola transacción.

Una orden sin reserva lanza `PermanentProcessingException` y va **a la DLQ al primer intento**. Lo
mismo pasa con un almacén descuadrado: un SKU que la reserva aparta y no existe, o menos `reserved`
del que la reserva dice. El dominio lanza `StockMismatchException`, que es Java puro, y la
aplicación la envuelve en `PermanentProcessingException` conservando la causa. Con las filas ya
bloqueadas, lo leído es lo que hay. Como transitoria recorrería los cuatro escalones (más de
12 min) para acabar en la DLQ como `retries-exhausted`, que apunta a un fallo pasajero que no fue.

`inventory.released.v1.reason` es el `reason` del `payment.failed.v1` que provocó la liberación
(`CARD_DECLINED`, `INSUFFICIENT_FUNDS`). Así `order.cancelled.v1` dice la causa real, igual que hoy
con `OUT_OF_STOCK`. Es el mismo criterio que ADR-009: el evento lleva el contexto que el paso
siguiente necesita.

## Alternativas consideradas

### A — Reemitir `inventory.released.v1` en cada liberación repetida

Daría una respuesta a cada disparador. Se descarta porque el primer evento ya está garantizado por
el outbox. Cada copia llegaría a una orden `CANCELLED`, se clasificaría como tardía (ADR-011) y
dejaría una fila `IGNORED_OUT_OF_ORDER` en el timeline por cada duplicado que la primera capa no
atrapara: ruido en el timeline sin ninguna información nueva.

### B — Ack silencioso, o reintento, cuando no hay reserva

Ack silencioso es lo más tolerante. Se descarta porque deja la orden en `COMPENSATING` para siempre
y sin ninguna señal: el timeout de la 3.7 solo vigila `PENDING` e `INVENTORY_RESERVED` (§5.4).
Reintentar tampoco sirve: la reserva se habría comiteado antes de que existiera el pago, así que
esperar no la va a crear. Lo que no debería pasar nunca va a la DLQ, que es donde alguien lo ve.

### C — Motivo fijo `PAYMENT_FAILED`, u `order-service` lo busca en su timeline

El motivo fijo es lo más simple, pero `order.cancelled.v1` perdería la causa. Buscarlo en el
timeline obligaría a `order-service` a leer el payload de un evento anterior de `order_event_log`
como dato de negocio, y el `reason` de `inventory.released.v1` dejaría de significar algo para
cualquier otro consumidor.

### D — Bloqueo optimista (`@Version`) en `stock_reservation` en vez de `FOR UPDATE`

Necesita una migración y convierte la carrera en un fallo transitorio: el perdedor iría al escalón
de 5 s en vez de esperar unos milisegundos al cerrojo. El stock ya se bloquea con `FOR UPDATE` al
reservar, así que usar el mismo mecanismo aquí es más coherente.

## Consecuencias

**Positivas**

- La liberación es idempotente en dos capas: `processed_message` por mensaje y el estado de la
  reserva por orden, sea cual sea el disparador.
- El stock vuelve sin necesitar histórico: la reserva guarda sus líneas, y el stock nunca se
  descontó, solo se movió a `reserved`.
- No hay interbloqueo con la reserva: ninguna reserva bloquea la fila de otra orden, y el stock se
  toma en el mismo orden de SKU en los dos caminos.

**Negativas**

- **Es idempotente pero no conmutativa en sentido fuerte.** Si una liberación llegara antes que la
  reserva, iría a la DLQ, y el `order.created.v1` que llegara después apartaría stock para una
  orden ya cancelada. Hoy no puede pasar porque el pago necesita la reserva. El timeout de la 3.7
  desde `PENDING` crea justo ese caso y tendrá que resolverlo (por ejemplo, con una reserva
  `RELEASED` sin líneas que convierta el `order.created.v1` tardío en no-op).
- **Gana el primer motivo.** Si la orden se libera una vez por `CARD_DECLINED` y luego llega el
  timeout de la 3.7, el segundo motivo solo queda en el log.
- **`inventory-service` depende del enum de motivos de pagos.** Lee `PaymentFailedV1.Reason`. Un
  valor nuevo en `payment.failed.v1` no se puede deserializar en un `inventory-service` sin
  actualizar, y el mensaje acabaría en la DLQ como permanente. `order-service` ya tenía esta misma
  dependencia: es el coste del enum cerrado en el contrato (ADR-008), no algo que añada esta
  decisión, pero ahora afecta a dos consumidores.
- **Una orden en la DLQ por falta de reserva o por descuadre se queda en `COMPENSATING`** hasta que
  alguien actúe. Es lo que se quiere (es una anomalía), pero no se repara sola. Si alguien corrige
  el almacén a mano, el replay de la DLQ (ADR-013) la termina.
- **El consumidor decide qué es permanente además del clasificador.** `ErrorClassifier` no puede
  conocer las excepciones de dominio de cada servicio, así que es `ReleaseStockService` quien
  traduce `StockMismatchException`. Una excepción de dominio nueva que también fuera permanente
  necesitaría su propia traducción. Si se olvida, se reintenta: es lo seguro, aunque lento.

## Cuándo revisitar esta decisión

Cuando la 3.7 añada el timeout de saga como segundo disparador de la liberación. Si la liberación
puede llegar antes que la reserva, que no haya reserva deja de ser una anomalía y la regla "sin
reserva → DLQ" tiene que cambiar por una reserva liberada de antemano.

También si una reserva pudiera liberarse en parte (devoluciones por línea): entonces `RELEASED`
deja de ser binario y el estado no basta como segunda capa.

## Referencias

- `docs/PLAN.md` §2.4 (flujo de compensación), §4.5 (`stock_reservation`), §5.4 (saga y timeout)
- ADR-009 (contexto de saga en los eventos), ADR-010 (clasificación de errores), ADR-011 (eventos
  adelantados y tardíos)
