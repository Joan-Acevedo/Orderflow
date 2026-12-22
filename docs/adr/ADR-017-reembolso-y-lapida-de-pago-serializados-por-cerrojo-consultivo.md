# ADR-017 — El vencimiento reembolsa el cobro o deja una lápida, y un cerrojo consultivo por orden lo serializa con el cobro

- **Estado:** Aceptada
- **Fecha:** 2026-12-21
- **Contexto del sprint:** S3, tarea 3.7b de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-09 (compensación), RF-11 (timeout de saga)

## Contexto

ADR-016 cerró el stock de una orden vencida, pero no el cobro. Dejó tres casos en los que una
orden cancelada por timeout acaba cobrada:

1. `payment-service` estaba caído al vencer la orden y, al volver, procesa el
   `inventory.reserved.v1` que tenía en cola;
2. el cobro se salva en el tercer o cuarto escalón de retry, después del umbral de 2 min;
3. la orden vence en `PENDING` porque inventario estaba caído o `order.created.v1` no salía del
   outbox. Inventario reserva igualmente, y después payment cobra.

En los tres casos `payment.succeeded.v1` llega tarde a la saga y se ignora (ADR-011). En el segundo
y el tercero, `order.timed_out.v1` llega a payment **antes** que el cobro. Hacen falta dos piezas:
una lápida que impida cobrar después, y un reembolso para el cobro que ya se hizo.

Quedan abiertas tres preguntas:

- **Cómo se serializan el cobro y el vencimiento de la misma orden.** Los dos llegan por la misma
  cola, que tiene entre 2 y 8 consumidores, y pueden ejecutarse a la vez. El cobro llama al gateway
  **dentro** de su transacción y **antes** de insertar la fila de `payment`. Si las dos
  transacciones no se ven, el vencimiento no encuentra cobro, deja la lápida, y el cobro comitea
  igualmente: la orden queda cobrada y no la reembolsa nadie.
- **Dónde se guardan el reembolso y la lápida.** `payment` tiene un `CHECK` que exige importe,
  divisa y un desenlace coherente, y `Payment` es inmutable a propósito. La lápida no conoce el
  importe: `order.timed_out.v1` solo trae `orderId` y `timedOutAt`.
- **Quién consume el aviso del reembolso.** `q.order.saga` está enlazada a `payment.#` y lo
  recibirá sin que nadie toque la topología.

## Decisión

**El evento.** `q.payment.inventory-reserved` se enlaza también a `order.timed_out.v1`. El
consumidor sigue siendo `payment.inventory-reserved`, por el mismo motivo que en inventario
(ADR-016): no se renombra una cola durable para un evento más.

**El cerrojo.** El cobro y el vencimiento empiezan tomando `pg_advisory_xact_lock` sobre una clave
de 64 bits derivada del `orderId`, dentro de la transacción del `IdempotentHandler`. Postgres lo
suelta al comitear o al revertir. El segundo en llegar espera al primero y lee lo que comiteó.

**El vencimiento**, con el cerrojo:

- deja la lápida en `timed_out_order` (`INSERT … ON CONFLICT DO NOTHING`), haya cobro o no;
- con un cobro `SUCCEEDED` sin reembolso, llama a `gateway.refund()`, guarda la fila en `refund`
  y escribe `payment.refunded.v1(orderId, paymentId, refundId, amount, reason SAGA_TIMEOUT)` en el
  outbox. El reembolso es por el importe entero;
- con el cobro ya reembolsado, `FAILED` o inexistente, no hace nada más y no emite nada.

**El cobro**, con el cerrojo: si la orden ya tiene cobro o lápida, hace ack **sin llamar al
gateway** y sin evento.

**El gateway.** `refund()` pasa por el mismo circuit breaker que el cobro (ADR-014). Con el
circuito abierto devuelve `NotAttempted`, que se lanza como transitorio y va al escalón de retry.
El simulador siempre reembolsa.

**Las tablas** (V4): `refund`, con `UNIQUE (payment_id)` como segunda capa contra un doble
reembolso, y `timed_out_order`, con el `orderId` como clave primaria. `payment` y `Payment` no
cambian.

**El aviso.** `order-service` recibe `payment.refunded.v1` por `payment.#` y lo descarta con ack,
como cualquier evento de pago que no mueve la orden. `notification-service` no lo recibe
(`order.#`).

## Alternativas consideradas

### A — Lápida en `payment` y choque en el `UNIQUE (order_id)`, como en inventario

Es lo que hizo ADR-016 con la reserva: la transacción que pierde el `INSERT` falla, el fallo se
clasifica como transitorio y el reintento encuentra la fila de la otra. Se descarta porque aquí el
choque llega tarde: el cobro ya llamó al gateway cuando falla su `INSERT`. Con el simulador no pasa
nada, pero con un proveedor real el cargo queda hecho y su registro se revierte. El reintento ve la
lápida y no cobra, pero tampoco reembolsa, porque no queda constancia del cargo. Además cuesta un
escalón (5 s), igual que en inventario.

### B — Una tabla que solo existe para bloquearla

Cada camino haría `INSERT … ON CONFLICT DO NOTHING` de una fila por orden y luego
`SELECT … FOR UPDATE` sobre ella. Es correcto y equivale al cerrojo consultivo. Se descarta porque
la tabla no guarda ningún dato: es un cerrojo con esquema, migración y filas que nadie borra.

### C — Transacciones `SERIALIZABLE`

Postgres abortaría una de las dos con `serialization_failure`, que se reintentaría como transitorio.
Se descarta por el mismo motivo que A: el aborto llega al comitear, después de llamar al gateway.
Además cambiaría el aislamiento de todo lo que hace el consumidor, `processed_message` y outbox
incluidos.

### D — Ampliar `payment` con los estados `REFUNDED` y `VOIDED`

La lápida sería un `payment` `VOIDED` y el reembolso un cambio de estado. Se descarta porque la
lápida no conoce el importe ni la divisa: `amount` y `currency` tendrían que admitir nulos, y el
`CHECK` de desenlace coherente crecería con dos ramas. `Payment` dejaría de ser inmutable, y un
cobro reembolsado no es un cobro que cambió de desenlace: es otro hecho, con su propio
identificador.

### E — Reembolsar solo al ver `order.timed_out.v1`, sin lápida

Se descarta en ADR-016: en los casos 2 y 3 el vencimiento llega antes que el cobro, y no habría nada
que reembolsar todavía.

### F — Que `order-service` pida el reembolso al ignorar un `payment.succeeded.v1` tardío

La saga ya sabe cuándo un cobro llega a una orden cancelada (`IGNORED_OUT_OF_ORDER`). Podría emitir
una petición de reembolso, y payment no necesitaría lápida ni cerrojo. Se descarta porque la orden
se cobraría siempre y luego se devolvería: el cliente ve el cargo y su devolución en el extracto, y
el proveedor cobra comisión por los dos. Con la lápida, en los casos 2 y 3 no se cobra.

## Consecuencias

**Positivas**

- Cierra la consecuencia negativa de ADR-016. En los tres casos, la orden vencida acaba sin cobrar
  o reembolsada.
- Si la lápida llega antes, el cobro no llama al gateway: no hay cargo que deshacer.
- El reembolso es idempotente en dos capas, como la liberación de stock (ADR-015): la marca de
  `processed_message` por mensaje, y la fila de `refund` por cobro. Un segundo vencimiento con otro
  `message_id` hace ack sin reembolsar y sin reemitir el evento.
- `Payment` sigue inmutable.

**Negativas**

- **El cerrojo no se ve en el esquema.** Solo aparece en `pg_locks` mientras dura, y su clave es
  un XOR de las dos mitades del UUID. Dos órdenes distintas pueden compartir clave y esperarse entre
  sí. No rompe nada, pero es una espera que nada explica.
- **El cerrojo solo existe dentro de una transacción.** Fuera de ella, en autocommit, Postgres lo
  suelta al acabar la propia sentencia y no protege nada. El adaptador se niega a tomarlo sin una
  transacción activa, en vez de fallar en silencio.
- **El cerrojo se mantiene durante la llamada al gateway.** Son 80 ms con el simulador; con un
  proveedor real, segundos. Un vencimiento espera al cobro en curso de su orden y ocupa un hilo del
  consumidor mientras tanto.
- **El reembolso pasa dentro de la transacción de base de datos**, con el mismo límite que el
  cobro: contra un proveedor real no sería atómico. La clave de idempotencia del reembolso tendría
  que ser el `paymentId`.
- **Un reembolso que no se puede hacer acaba en la DLQ.** Si el gateway sigue caído tras los cuatro
  escalones, la orden queda `CANCELLED` y cobrada hasta que alguien haga el replay (ADR-013). El
  simulador no modela un reembolso rechazado (por ejemplo, una tarjeta cerrada). Uno real
  necesitaría su propio evento.
- **El timeline no muestra el reembolso.** `order-service` descarta `payment.refunded.v1`, así que
  `GET /orders/{id}/events` acaba en la cancelación sin decir que se devolvió el dinero.
- **`timed_out_order` guarda una fila por cada orden vencida**, aunque payment nunca la llegara a
  cobrar. No tiene purga.

## Cuándo revisitar esta decisión

- Cuando haya un gateway real: clave de idempotencia del reembolso y evento para el reembolso
  rechazado.
- Si `payment-service` añade otro camino que actúe sobre la misma orden (captura diferida,
  reembolso parcial): tendrá que tomar el mismo cerrojo.
- Cuando el timeline o `notification-service` (tarea 4.4) tengan que contar el reembolso.
- Si las esperas por el cerrojo aparecen en las métricas de latencia del consumidor.

## Referencias

- `docs/PLAN.md` §4.4 (máquina de estados), §5.4 (saga, compensación y timeout), §7.3 (saga
  estancada)
- ADR-011 (eventos tardíos), ADR-013 (replay de la DLQ), ADR-014 (circuit breaker), ADR-015
  (compensación idempotente por estado), ADR-016 (timeout de saga y lápida de inventario)
- PostgreSQL, cerrojos consultivos: https://www.postgresql.org/docs/17/explicit-locking.html#ADVISORY-LOCKS
