# ADR-016 — El timeout de saga lo barre un job con ShedLock y la liberación la dispara `order.timed_out.v1`

- **Estado:** Aceptada
- **Fecha:** 2026-12-21
- **Contexto del sprint:** S3, tarea 3.7 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-11 (timeout de saga), RF-09 (compensación)

## Contexto

Una orden se queda parada si el siguiente paso de la saga no llega: en `PENDING` cuando
`inventory-service` está caído o `order.created.v1` no sale del outbox, y en `INVENTORY_RESERVED`
cuando `payment-service` está caído. Hoy esa orden se queda así para siempre, con el stock apartado.

El plan fija la regla (§5.4): un job cada 30 s, umbral de 2 min sobre `status_changed_at`,
`PENDING → CANCELLED(SAGA_TIMEOUT)` e `INVENTORY_RESERVED → COMPENSATING` más un evento que haga
liberar el stock. Con réplicas, ShedLock. Quedan abiertas cinco preguntas:

- **Qué evento pide la liberación.** Hoy `inventory-service` solo libera con `payment.failed.v1`.
- **Qué hace inventario si no hay reserva.** ADR-015 lo dejó pendiente. Con el timeout desde
  `PENDING`, la petición de liberar puede adelantar a `order.created.v1`. Pasa cuando ese evento
  estaba en un escalón de retry o tenía la publicación aplazada en el outbox. Si inventario manda
  la petición a la DLQ, la reserva que llegue después aparta stock para una orden cancelada.
- **Qué pasa si dos réplicas barren a la vez, o si el barrido coincide con un evento de la saga**
  que mueve la misma orden.
- **Qué versión de ShedLock.** La 7.x se compila contra Spring 7.1 y la línea 3.5 de Boot fija
  Spring 6.2.19.
- **Cómo guarda la hora la tabla de ShedLock** sin romper el invariante 10 (`timestamptz`).

Un dato condiciona todo lo demás. El umbral de 2 min es menor que la escalera de reintentos
(5 s + 30 s + 2 min + 10 min = 12 min 35 s). Un evento de la saga que vuelve de los escalones
tercero o cuarto llega cuando la orden ya venció.

## Decisión

**El job.** `SagaTimeoutJob` corre en `order-service` con `@Scheduled` (cada 30 s) y
`@SchedulerLock(name = "saga-timeout")`. En cada pasada lee hasta 100 órdenes en `PENDING` o
`INVENTORY_RESERVED` con `status_changed_at` anterior al corte, y vence cada una **en su propia
transacción**. La orden se carga con `SELECT … FOR UPDATE` y se vuelve a comprobar que sigue
parada. Si un evento de la saga la movió entre la lectura y el cerrojo, no se hace nada.

**El evento.** Vencer una orden escribe en el outbox un evento nuevo, `order.timed_out.v1`
(`orderId`, `timedOutAt`), en la misma transacción que el cambio de estado y la fila del timeline:

- desde `PENDING`: la orden pasa a `CANCELLED` y salen `order.timed_out.v1` y
  `order.cancelled.v1(reason SAGA_TIMEOUT)`. La causación del segundo es el id del primero;
- desde `INVENTORY_RESERVED`: la orden pasa a `COMPENSATING` y sale `order.timed_out.v1`.

`q.inventory.order-created` se enlaza a `order.timed_out.v1`, y ante él inventario:

- con la reserva en `RESERVED`, la libera como en ADR-015 y emite
  `inventory.released.v1(reason SAGA_TIMEOUT)`. La saga cierra
  `COMPENSATING → CANCELLED(SAGA_TIMEOUT)`;
- con la reserva en `RELEASED`, no hace nada: gana el primer motivo;
- **sin reserva, deja una lápida**: una reserva `RELEASED` sin líneas. Un `order.created.v1` tardío
  encuentra la reserva de esa orden y no hace nada, igual que con un duplicado.

`payment.failed.v1` sin reserva sigue yendo a la DLQ (ADR-015). El pago necesita la reserva, así
que ahí la falta de reserva sigue siendo una anomalía.

**La concurrencia.** La corrección no depende de ShedLock. El `FOR UPDATE` y la segunda
comprobación hacen inocuo cualquier solape: dos barridos a la vez, un barrido que dura más que
`lockAtMostFor` o un evento de la saga que llega a la vez. ShedLock garantiza que solo **una**
réplica barre en cada momento, para no repetir trabajo.

**ShedLock 6.12.0**, con `JdbcTemplateLockProvider` y la hora **de la JVM**. La tabla `shedlock`
usa `timestamptz`.

## Alternativas consideradas

### A — Liberar con `order.cancelled.v1`

Inventario liberaría al ver cualquier cancelación. Se descarta porque desde `INVENTORY_RESERVED`
la orden no se cancela hasta que vuelve el stock (§4.4, `COMPENSATING`). Emitir `order.cancelled.v1`
antes rompería su significado de estado terminal, y `notification-service` (`order.#`) avisaría al
cliente de una cancelación que todavía no ha ocurrido.

### B — Que `order-service` emita `payment.failed.v1(SAGA_TIMEOUT)`

Reutilizaría el camino de la 3.6 sin tocar inventario. Se descarta por tres motivos:

- un servicio publicaría hechos de otro agregado, con un `source` falso;
- `PaymentFailedV1.Reason` es un enum cerrado, así que añadir el valor exigiría `.v2` (ADR-008);
- `q.order.saga` recibiría el evento de vuelta y lo aplicaría como si el pago hubiera fallado.

### C — Solo `FOR UPDATE SKIP LOCKED`, sin ShedLock

Sería correcto: cada réplica tomaría órdenes distintas. Se descarta porque cada réplica ejecutaría
la consulta cada 30 s. Además, para mantener los cerrojos de `SKIP LOCKED`, todo el lote tendría
que ir en una sola transacción, y entonces una orden que falla revierte las demás. También pesa una
razón honesta: el job con ShedLock es la pieza que se reutiliza en Reservo (§14), y aprenderla aquí
es parte del objetivo.

### D — ShedLock 7.x

Es la línea actual y declara soporte para Boot 3.5. Se descarta porque su POM declara
`spring-context`/`spring-jdbc` 7.1.0. Gradle resuelve el conflicto hacia la versión mayor, por
encima de la 6.2.19 que recomienda el BOM, y metería Spring 7 en un Boot 3.5. La 6.12.0 declara la
6.2.10 y el BOM gana. Es el mismo problema que llevó a fijar Resilience4j en 2.3.0 (ADR-014).

### E — Hora de la base (`usingDbTime()`)

Protege del desfase de relojes entre réplicas. Se descarta porque en Postgres escribe
`timezone('utc', CURRENT_TIMESTAMP)`, que es un `timestamp` sin zona. Con columnas `timestamptz` se
interpretaría en la zona de la sesión. Cada réplica la toma de su JVM, así que dos réplicas en zonas
distintas leerían los cerrojos desplazados. Con columnas `timestamp`, la tabla violaría el
invariante 10. Con la hora de la JVM, el driver envía el instante con su desplazamiento y
`timestamptz` lo guarda exacto. El desfase entre relojes no rompe nada, porque el solape es inocuo.

### F — Inventario ignora el timeout sin reserva, o lo manda a la DLQ

Ignorarlo dejaría que el `order.created.v1` tardío apartara stock para una orden ya cancelada, sin
que nadie lo liberase nunca. La DLQ tampoco sirve: aquí la falta de reserva es un caso previsto, no
una anomalía, y además dejaría el mismo stock huérfano.

## Consecuencias

**Positivas**

- Ninguna orden se queda parada en `PENDING` ni en `INVENTORY_RESERVED`, y el stock que apartó
  vuelve con el mismo mecanismo idempotente de la 3.6.
- La liberación es conmutativa con la reserva: da igual cuál de las dos llegue primero a
  inventario, y si llegan a la vez, el reintento converge (lo prueba `StockReleaseIT`). Esto cierra
  la consecuencia negativa que ADR-015 dejó abierta. Lo que no cierra es el cobro, en el caso de
  abajo.
- El timeline cuenta el vencimiento: una fila `order.timed_out.v1` con su origen y su destino, y
  una sola correlación en toda la saga.

**Negativas**

- **Una orden cancelada por timeout puede acabar cobrada, y no hay reembolso.** Hay tres casos:
  - si `payment-service` está caído al vencer el timeout, al volver procesa el
    `inventory.reserved.v1` que tenía en cola y cobra;
  - si el cobro se reintenta en el tercer o cuarto escalón, el éxito llega después del timeout;
  - si la orden vence en `PENDING` porque inventario estaba caído, o porque `order.created.v1` no
    salía del outbox, los dos eventos llegan a `q.inventory.order-created` en orden. La lápida no
    actúa: inventario reserva, payment cobra y, después, el vencimiento devuelve el stock. Este es
    justo el atasco que motiva el timeout.

  En los tres casos `payment.succeeded.v1` llega tarde a la saga y se ignora (ADR-011). La orden
  queda `CANCELLED`, el stock devuelto y el cliente cobrado. No basta con reembolsar al ver
  `order.timed_out.v1`: en el segundo y el tercer caso payment lo ve **antes** de cobrar. Hacen falta
  dos piezas en `payment-service`:
  - su propia lápida, para no cobrar un `inventory.reserved.v1` de una orden ya vencida;
  - el reembolso, para un cobro que ya se hizo.

  Queda propuesto como tarea 3.7b en `docs/PLAN.md` §10.
- **El timeout trunca la escalera de reintentos de los pasos de la saga.** Con 2 min de umbral, los
  dos últimos escalones (2 min y 10 min) ya no pueden salvar una orden. Subir el umbral por encima
  de 12 min 35 s haría esperar ese tiempo a cada orden atascada. Se mantiene el de §5.4 y el valor
  es configurable (`orderflow.saga.timeout.after`).
- **`stock_reservation` guarda filas que no son reservas.** Las lápidas no tienen líneas. Un
  informe que cuente reservas tiene que filtrar por `lines <> '[]'`.
- **Una carrera deja una fila `IGNORED_OUT_OF_ORDER` en el timeline.** Ocurre cuando la reserva se
  comitea justo antes de vencer la orden desde `PENDING`. Inventario libera y su
  `inventory.released.v1` llega a una orden ya `CANCELLED`. El stock vuelve, que es lo que importa.
- **La lápida y la reserva pueden chocar.** Si `order.timed_out.v1` y `order.created.v1` se
  procesan a la vez, las dos transacciones intentan insertar la fila de la orden. El
  `UNIQUE (order_id)` hace fallar a una, el fallo se clasifica como transitorio (ADR-010) y su
  reintento encuentra la fila de la otra. Es correcto, pero esa operación tarda un escalón (5 s).
  `StockReleaseIT` fuerza esta carrera en un orden fijo.
- **`COMPENSATING` no tiene timeout.** Si inventario está caído, la orden espera a que vuelva, y el
  outbox garantiza la entrega. Si la liberación acaba en la DLQ (descuadre, ADR-015), la orden
  espera a que alguien actúe.
- **ShedLock suelta el cerrojo sin mirar quién lo tiene.** Con la hora de la JVM, el unlock es
  `UPDATE shedlock … WHERE name = ?`. Si un barrido dura más que `lockAtMostFor` y otra réplica
  toma el cerrojo, la primera se lo quita al acabar y puede entrar una tercera. Es otra razón para
  que la corrección no dependa de ShedLock. Lo descubrió `SagaTimeoutIT`: el cerrojo de "otra
  réplica" que el test escribía lo borraba el barrido que estaba en curso.
- **Es el primer `@Scheduled` de negocio.** El planificador por defecto de Spring tiene un hilo, y
  el próximo job (la purga de `processed_message`) lo compartirá. Un barrido lento retrasaría al
  otro.
- **Se publica un evento nuevo que todavía nadie más consume.** `q.notification.order` lo recibe
  por `order.#`. La tarea 4.4 tendrá que decidir qué hace con él.

## Cuándo revisitar esta decisión

- Cuando `payment-service` consuma `order.timed_out.v1` (tarea 3.7b): el vencimiento pasará a
  compensar también el cobro, y no solo el stock.
- Si cambian el umbral o los escalones de retry, de modo que uno deje de ser mucho menor que el
  otro.
- Cuando haya un segundo job programado: hará falta un pool propio para que no compartan el hilo.
- Si las órdenes atascadas en `COMPENSATING` dejan de ser excepcionales (alerta de la 4.3).

## Referencias

- `docs/PLAN.md` §4.4 (máquina de estados), §5.4 (saga, compensación y timeout), §7.3 (saga
  estancada)
- ADR-008 (versionado de eventos), ADR-010 (clasificación de errores), ADR-011 (eventos adelantados
  y tardíos), ADR-014 (Resilience4j fijado por el BOM), ADR-015 (compensación de stock)
- ShedLock, tabla de compatibilidad y proveedor JDBC: https://github.com/lukas-krecan/ShedLock
