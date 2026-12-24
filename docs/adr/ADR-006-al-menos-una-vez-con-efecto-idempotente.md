# ADR-006 — OrderFlow entrega al menos una vez y hace idempotente el efecto; no promete exactly-once ni orden

- **Estado:** Aceptada
- **Fecha:** 2026-12-23
- **Contexto del sprint:** S4, tarea 4.9 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-01, RNF-02, RF-06

## Contexto

Las piezas ya están construidas y probadas. Cada una tiene su ADR, pero ninguna dice qué garantiza
el sistema de punta a punta. ADR-001, ADR-002 y ADR-003 remiten aquí para explicar por qué no se
promete exactly-once.

Lo que existe:

- **Outbox** (ADR-002). El evento se escribe en `outbox_event` en la transacción del negocio. El
  publicador marca la fila después del publisher confirm. Los mensajes salen `PERSISTENT` a colas
  clásicas durables.
- **Consumo** (ADR-003). Ack manual después del commit. `processed_message` y el efecto comitean
  juntos. La métrica `orderflow.messages.processed{result="duplicate"}` cuenta lo absorbido.
- **Copias** (ADR-005, ADR-012, ADR-013). El retry, la DLQ y el replay publican una copia con
  confirm + `mandatory` y solo después confirman el original.
- **Efectos fuera de la base de datos.** El email (ADR-022) y el cobro al gateway, que lleva el
  `orderId` como clave de idempotencia (`ChargeRequest`).

En este sistema, un mensaje se puede repetir por cinco caminos. Cuatro tienen un test que los
provoca; el tercero, no:

1. **El confirm del outbox no llega, o el proceso muere entre el confirm y el commit del lote.** La
   fila sigue pendiente y se publica otra vez. `OutboxPublisherIT` cierra el canal antes del confirm.
   `DuplicateMessageChaosIT` vuelve a publicar a mano lo que el publicador repetiría.
2. **El consumidor muere entre su commit y el ack.** El broker lo entrega de nuevo
   (`ConsumerCrashChaosIT`).
3. **La copia a un escalón o a la DLQ queda confirmada, pero el ack del original se pierde.** Quedan
   dos copias del mensaje. Ningún test lo provoca. Para el consumidor es el camino 2: el mismo
   mensaje llega dos veces.
4. **El replay de la DLQ confirma la copia y muere antes del `basicAck`.** El mensaje queda en la
   cola de trabajo y en la DLQ (ADR-013). `DeadLetterReplayerTest` hace fallar ese ack.
5. **Alguien vuelve a mandar un mensaje que ya se procesó.** `DuplicateDeliveryIT` lo hace 50 veces
   en paralelo y obtiene una sola reserva.

Ninguno se puede cerrar del lado del productor. Los caminos 2 a 4 ocurren después de que el broker
entregó.

## Decisión

**Cada salto entrega al menos una vez, y el efecto en la base de datos del consumidor ocurre una vez
por `(consumidor, message_id)`.** El sistema no promete exactly-once ni orden. Un efecto que sale de
la base de datos es al menos una vez.

| Tramo | Garantía | Cómo | Dónde se repite o se para |
|---|---|---|---|
| negocio → outbox | atómico | la misma transacción | — |
| outbox → broker | al menos una vez | confirm antes de marcar la fila | camino 1 |
| broker → consumidor | al menos una vez | colas durables, `PERSISTENT`, ack manual después del commit, copias confirmadas antes del ack | caminos 2 a 5; un mensaje en la DLQ queda parado hasta el replay |
| consumidor → su base de datos | una vez por `(consumidor, message_id)` | marca y efecto en la misma transacción, y una segunda capa por estado o clave de negocio | la purga de `processed_message`, si se programa (ver Consecuencias) |
| consumidor → fuera | al menos una vez | el email se deduplica por `(order_id, notification_type)`; el cobro manda el `orderId` como clave | la caída entre el efecto y el commit |

- **Sin orden, ni global ni por orden.** `SKIP LOCKED`, el backoff del outbox y los escalones
  reordenan. Los consumidores reintentan lo que llega antes de tiempo e ignoran lo que llega tarde
  (ADR-011).
- **"Al menos una vez" vale mientras el broker conserve su disco.** Hay un nodo y colas clásicas.
- **En el README se dice así,** en *Guarantees* y en *What it does not guarantee*.

## Alternativas consideradas

### A — Como mucho una vez (auto-ack, publicar sin confirm o dentro de la transacción)

Es lo más simple y no deja duplicados. Se descarta porque cada caída pierde eventos: un ack
automático confirma un mensaje que el consumidor no llegó a procesar, y una publicación sin confirm
puede no haber llegado. RNF-01 lo prohíbe. `OutboxAtomicityIT` y `BrokerRestartChaosIT` existen
para que nadie vuelva a este punto sin que el build lo note.

### B — Exactly-once con una transacción distribuida (XA, 2PC)

Que el commit en Postgres y la publicación en RabbitMQ sean una sola transacción. Se descarta
porque RabbitMQ no participa en XA. Las transacciones AMQP (`tx.select`) son de un canal y no cubren
la base de datos. Además, el 2PC solo cubriría el lado del productor, y los caminos 2 a 4 están del
lado del consumidor.

### C — La semántica exactly-once de Kafka

El productor idempotente y las transacciones de Kafka dan exactly-once en el ciclo leer, procesar y
escribir, siempre que todo ocurra dentro de Kafka. Se descarta porque aquí el efecto se escribe en
Postgres y en SMTP, fuera de esa transacción. Con Kafka, el consumidor seguiría necesitando
`processed_message`. Además, el broker es RabbitMQ (ADR-001).

### D — Deduplicar en el broker por `message_id`

Con un plugin de deduplicación de terceros, el broker descarta lo que ya vio dentro de una ventana.
Se descarta porque solo cubre el camino 1. La redelivery tras la caída del consumidor y el replay
traen un mensaje que el broker ya entregó, y esos son los duplicados que importan aquí. Encima
sería un plugin más que mantener, el mismo motivo que pesó contra el retraso por plugin en ADR-005.

## Consecuencias

**Positivas**

- **Un solo mecanismo absorbe los cinco caminos,** y también uno que nadie haya previsto. El retry,
  la DLQ y el replay pueden ser pesimistas, confirmar la copia antes del ack, porque duplicar es
  inocuo.
- **Cada afirmación del README se puede comprobar.** Los duplicados se cuentan en Prometheus, y
  cuatro de los cinco caminos tienen un test que los provoca.

**Negativas**

- **Todo consumidor nuevo tiene que ser idempotente, y nada en el build lo comprueba.**
  `ListenerInvariantsVerifier` mira el ack manual y el requeue, pero no que el listener pase por
  `IdempotentHandler`. El invariante 2 depende de la revisión, y no hay reglas de ArchUnit.
  *(Desde ADR-026 hay ArchUnit, pero solo vigila `domain/`.)*
- **La segunda capa no es uniforme.** Debajo de `processed_message` hay un estado o una clave de
  negocio distinta en cada handler: la reserva `RELEASED` (ADR-015), `UNIQUE (order_id)` en
  reservas y pagos, las lápidas (ADR-016, ADR-017) y los eventos tardíos de la saga (ADR-011). Hoy
  la purga no está programada y la marca dura para siempre, así que esa capa no se usa. Cuando se
  programe a 30 días (§4.2), el replay de un mensaje más viejo pasará la marca, y la segunda capa
  será lo único que lo pare.
- **`processed_message` crece sin límite** mientras nada llame a `purgeOlderThan`. Está en
  *Known limitations* del README.
- **El cobro se puede repetir contra el gateway.** El gateway se llama dentro de la transacción del
  consumidor. Si el proceso muere entre la autorización y el commit, la redelivery vuelve a cobrar
  con el mismo `orderId`. Un proveedor real deduplica por esa clave. El simulador no lo modela: no
  guarda estado por orden, salvo el contador de `FLAKY_3_TIMES`. `UNIQUE (order_id)` garantiza una
  sola fila en `payment`, no un solo cobro.
- **Un email se puede repetir** (ADR-022).
- **Los consumidores cargan con el desorden:** reintentan lo adelantado, ignoran lo tardío y dejan
  lápidas. Es lógica de dominio que con orden garantizado no existiría.
- **"No se pierde" depende del disco de un solo nodo.** Si se pierde el disco del broker, se pierde
  lo que había en las colas, en los escalones y en la DLQ. Las filas del outbox no se borran, con
  `published_at` puesto, así que se podrían volver a publicar, pero no hay herramienta para hacerlo.
- **Un mensaje en la DLQ no se ha entregado.** "Al menos una vez" significa en la práctica "al menos
  una vez, o en la DLQ hasta que alguien haga el replay". Una compensación en la DLQ deja su orden
  en `COMPENSATING`.

## Cuándo revisitar esta decisión

- **Cuando aparezca un efecto que no admita repetición y cuyo destino no acepte una clave de
  idempotencia** (un proveedor de pagos real sin `Idempotency-Key`, un webhook de terceros). Ahí
  hace falta guardar la intención antes de llamar y conciliar después, no más reintentos.
- **Cuando se programe la purga de `processed_message`.** La retención tiene que superar la vida
  máxima de un mensaje: la escalera de retry (12 min 35 s) más lo que pueda pasar en la DLQ. Antes
  de programarla, hay que revisar que cada handler tenga segunda capa.
- **Si se pasa a quorum queues o a un cluster.** "No se pierde" pasaría a "no se pierde mientras haya
  quórum", y habría que reescribir la última fila de la tabla de garantías del README.
- **Si un consumidor necesita orden por agregado.** Ver las dos salidas de ADR-002: un solo
  publicador, o particionar el lote por `hash(aggregate_id)`.

## Referencias

- ADR-001, ADR-002, ADR-003, ADR-005, ADR-010 a ADR-013, ADR-015 a ADR-017, ADR-022
- `docs/PLAN.md` §5.1 (outbox), §5.2 (idempotencia), §5.3 (retry y DLQ), §4.2 (purga)
- `README.md` § *Guarantees* y § *What it does not guarantee*
- RabbitMQ, *Consumer Acknowledgements and Publisher Confirms*: https://www.rabbitmq.com/docs/confirms
- RabbitMQ, *Reliability Guide*: https://www.rabbitmq.com/docs/reliability
- CloudEvents 1.0, atributo `id`: «Consumers MAY assume that Events with identical `source` and `id`
  are duplicates». https://github.com/cloudevents/spec/blob/main/cloudevents/spec.md
