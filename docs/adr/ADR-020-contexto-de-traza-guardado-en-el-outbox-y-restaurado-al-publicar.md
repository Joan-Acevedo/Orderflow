# ADR-020 — El outbox guarda el contexto de traza de quien escribe la fila y el publicador lo restaura como padre de un span propio que cubre el envío y el confirm

- **Estado:** Aceptada
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S4, tarea 4.2 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-07 (una traza que atraviesa HTTP → outbox → RabbitMQ → servicios)

## Contexto

Con la 4.1 (ADR-019), la traza cruza el broker en el header `traceparent` que escribe Spring AMQP,
pero el outbox la parte. `OutboxPublisher` corre en su propio hilo (`outbox-publisher`, un
`ScheduledExecutorService` y no un `@Scheduled`), sin span abierto, así que cada envío empieza una
traza nueva. Una orden confirmada son cinco trazas: la del POST y una por cada uno de los cuatro
eventos publicados (`order.created`, `inventory.reserved`, `payment.succeeded`, `order.confirmed`).
Solo las une la etiqueta `orderflow.correlation_id`.

Lo que ya existe y condiciona la decisión:

- **`outbox_event.headers` (jsonb)** ya está en las tres tablas de outbox y §4.1 del plan lo
  reserva para `traceparent` y `correlationid`. Hoy guarda el campo `traceparent` del sobre, que
  siempre es `null`.
- **Quien escribe la fila siempre tiene un span abierto**: el del POST en `CreateOrderService`, el
  CONSUMER de Spring AMQP en los consumidores, y el del `@Scheduled` que Boot instrumenta en el job
  de timeout de saga.
- **El span de envío de Spring AMQP toma como padre el span activo.**
  `TracingObservationHandler.getParentSpan` (Micrometer Tracing 1.5.12) usa `tracer.currentSpan()`
  cuando la observación no tiene padre. No hace falta abrir una observación para colgarle hijos.
- **En los IT de cada servicio el trazado está apagado** (`management.tracing.enabled: false`).
  En Boot 3.5.16 eso no quita el tracer ni el `Propagator` de OpenTelemetry: solo cambia los
  propagadores W3C por uno que no escribe nada y quita los exportadores. `common-messaging` no tiene
  actuator en sus tests y no tiene ninguno de los dos.
- **Presupuesto de la tarea: 1,5 h**, con la salida pactada en §12 si se atasca.

## Decisión

`OutboxAppender` inyecta con el `Propagator` de Micrometer el contexto del span activo en
`outbox_event.headers` (`traceparent`, y `tracestate` y `baggage` si los hay). `OutboxPublisher`
abre por cada fila un span `outbox publish <event_type>` cuyo padre es ese contexto, lo deja activo
mientras envía y espera el publisher confirm, y lo marca con error si el confirm no llega. El span de
envío de Spring AMQP cuelga de él. El campo `traceparent` del sobre no se toca.

El resto:

- **Los campos de propagación guardados no se copian al mensaje.** El `traceparent` del mensaje lo
  sigue escribiendo Spring AMQP (ADR-019): es el del span de envío, no el de quien escribió la fila.
- **Fila sin contexto → span raíz**, como antes de esta tarea: filas escritas sin trazado, o con un
  `traceparent` ilegible. El contexto se extrae con el hilo vacío, así que el span no hereda el que
  hubiera activo al publicar.
- **La traza nunca impide escribir ni publicar.** Si leer el contexto o abrir el span falla, la fila
  se guarda sin contexto o el span empieza una traza, con un WARN. Una excepción ahí tumbaría la
  transacción de negocio o desharía el lote entero, con las filas ya confirmadas.
- **Etiquetas del span:** `orderflow.correlation_id`, `orderflow.outbox.id`,
  `orderflow.outbox.event_type` y `orderflow.outbox.attempt`.
- **Con el trazado apagado** no se guarda contexto, porque el propagador no escribe nada, y cada
  span del outbox es raíz y no se exporta. **Sin tracer en el contexto** se usan `Tracer.NOOP` y
  `Propagator.NOOP`. Con dos tracers o dos propagadores, el arranque falla: caer a NOOP sin avisar
  partiría la traza.

## Alternativas consideradas

### A — Restaurar el contexto sin span propio

El publicador activaría el contexto guardado y Spring AMQP colgaría su span de envío directamente
del POST. Es menos código. Se descarta porque el tramo propio del outbox no se vería: ni la espera
entre el commit y la publicación, ni el confirm, ni sus fallos. Un confirm que no llega es justo lo
que el outbox gestiona, y en Jaeger saldría como un envío correcto (lo apuntaba ADR-019).

### B — Span links en vez de padre e hijo

Es lo que proponen las convenciones de mensajería de OpenTelemetry cuando un envío no forma parte
de la operación que lo originó. Se descarta porque Jaeger enseña cada traza por separado y solo
enlaza las referencias: la saga seguiría partida en cinco, que es lo que §8.1 quiere evitar.

### C — Que cada productor rellene el campo `traceparent` del sobre

La capa de aplicación de los cuatro servicios tendría que hablar con el tracer: la traza es
infraestructura y se colaría en los casos de uso. Además, el consumidor solo ve el campo después de
parsear el cuerpo. Se descarta.

### D — Una columna `traceparent` en `outbox_event`

Pide una migración nueva en tres servicios (invariante 7) para guardar lo que `headers` ya está
pensado para guardar. Se descarta.

### E — Que el appender rellene también el campo del sobre y los servicios dejen de copiarlo

Haría del campo un dato real: el contexto en el que nació el evento. Se descarta para esta tarea:
toca siete ficheros de servicio y tres IT, y la traza ya no lo necesita. Si se quita o se le da
ese sentido, se decide con el versionado de eventos (ADR-008, tarea 4.9).

## Consecuencias

**Positivas**

- **Una orden confirmada es una sola traza**, con raíz en el POST: SERVER → outbox → PRODUCER →
  CONSUMER → outbox → … Son 13 spans: el POST, y cuatro de outbox, cuatro de envío y cuatro de
  consumo.
- **El tramo del outbox se ve.** El hueco entre el final del POST y el inicio de su span de outbox
  es el retraso de publicación. Un confirm que no llega deja el span en rojo, y el reintento sale
  como otro span hermano bajo el mismo padre.
- **El muestreo se decide una vez, en la raíz.** El flag viaja en el `traceparent` guardado, así
  que con un muestreo menor del 100 % una saga sale entera o no sale.
- **Los servicios no cambian.** Ni código ni configuración: todo está en `common-messaging`.

**Negativas**

- **El span del outbox empieza cuando su padre ya terminó.** Jaeger lo dibuja fuera del intervalo
  del POST o del consumo que escribió la fila. Es lo que pasa con todo trabajo asíncrono, pero
  puede confundir a quien lea la traza sin saberlo.
- **Una traza puede durar horas.** Si el broker está caído, el outbox reintenta con backoff hasta
  `maxBackoff` y cada intento sale en la misma traza. La de una orden que esperó una caída de una
  hora dura una hora.
- **Una saga que vence no es una sola traza.** `order.timed_out` cuelga del span del job de timeout
  (`task saga-timeout-job.sweep`), no del POST: el vencimiento y la compensación quedan en otra
  traza, unida a la primera solo por la correlación.
- **Un barrido del timeout mezcla sagas en una traza.** Todas las órdenes que vence un barrido (hasta
  `batch-size`, 100) escriben su `order.timed_out` bajo el mismo span del job. Sus compensaciones,
  sin relación entre sí, acaban en una sola traza, y con un muestreo menor del 100 % se muestrean
  todas o ninguna.
- **Un span correcto no garantiza que la fila quedara publicada.** El span cubre el envío y el
  confirm, pero el `UPDATE published_at` comitea al final del lote. Si ese commit falla, la fila se
  reenvía y Jaeger enseña dos spans correctos para un mismo evento.
- **El `baggage` se guarda en la base.** Hoy nadie mete nada en él. El día que alguien lo haga con
  un dato personal, ese dato acaba en `outbox_event.headers`, que se conserva.
- **El campo `traceparent` del sobre sigue muerto.** Siempre es `null` y los consumidores lo siguen
  copiando de un evento al siguiente. Queda documentado en `EventEnvelope`.
  *(Se quitó en la 4.9, ADR-008.)*
- **`common-messaging` depende de la API de Micrometer Tracing** (`micrometer-tracing`), sin el
  puente. Es un jar de interfaces y lo trae Boot en su BOM.
- **Sin trazado, el mensaje sale sin `traceparent`.** Antes, el campo del sobre se copiaba al
  header. Ningún servicio lo rellenaba, así que en la práctica no cambia nada.

## Cuándo revisitar esta decisión

- **Cuando la 4.9 decida el versionado de eventos (ADR-008)**: el campo `traceparent` del sobre se
  quita en una `.v2` o pasa a ser el contexto en el que nació el evento (alternativa E).
  *(Resuelto en la 4.9: se quitó, sin `.v2`. ADR-008.)*
- **Si se instrumenta JDBC** (`datasource-micrometer`): el `UPDATE published_at` saldría como un
  span más y la negativa del commit del lote se vería en Jaeger.
- **Si el publicador pasa a enviar el lote en un solo envío**: un mensaje con varios padres ya no
  cabe en una relación padre e hijo, y habría que pasar a links (alternativa B).
- **Si las trazas del barrido del timeout estorban en Jaeger**: abrir una observación por orden
  dentro del barrido, para que cada vencimiento tenga su propia traza.

## Referencias

- `docs/PLAN.md` §4.1 (DDL del outbox), §8.1 (traza distribuida), §12 (riesgo de esta tarea)
- ADR-002 (outbox y `SKIP LOCKED`), ADR-019 (traza en headers AMQP)
- <https://www.w3.org/TR/trace-context/>
- <https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/>
- <https://docs.micrometer.io/tracing/reference/>
