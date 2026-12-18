# ADR-012 — Lo que va a la DLQ llega como copia con headers de diagnóstico, y el nack nativo queda de respaldo

- **Estado:** Aceptada
- **Fecha:** 2026-12-18
- **Contexto del sprint:** S3, tarea 3.3 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-08 (y prepara RF-10, tarea 3.4)

## Contexto

Hasta la 3.2, cuando un mensaje va a la DLQ el `ManualAckDispatcher` hace
`basicNack(requeue=false)`. El broker lo lleva por el DLX declarado en la cola de trabajo
(`x-dead-letter-exchange=orderflow.dlx`, `x-dead-letter-routing-key=q.<cola>.dlq`). Llega con
`x-death` (cola, motivo `rejected`, cuenta), pero sin nada sobre **por qué** falló. La excepción
solo está en el log de la réplica que lo procesó. Un nack no puede añadir headers.

A la DLQ llegan tres casos que hoy no se distinguen:

- **Permanente** (ADR-010): va directo, sin reintentos.
- **Transitorio que agotó los cuatro escalones:** 12 min 35 s después del primer fallo.
- **Transitorio cuya copia de retry no quedó a salvo:** el `RetryScheduler` no obtuvo el confirm.

Y dos restricciones:

- **La 3.4 (replay) necesita el destino original.** Tras un escalón, el mensaje vuelve por
  `orderflow.retry-return` con la routing key igual al nombre de la cola. `receivedExchange` y
  `receivedRoutingKey` ya no dicen a dónde se publicó.
- **Las trazas de Spring son largas.** Los primeros frames del contenedor de listeners ya pasan de
  4 KB. Un header sin límite puede superar el `frame_max` (128 KB por defecto en RabbitMQ), y eso
  cierra la conexión.

## Decisión

El dispatcher publica una **copia** del mensaje a `orderflow.dlx` con rk `q.<cola>.dlq`, como
`PERSISTENT`, por un canal propio, con publisher confirm + `mandatory`. Es la técnica del
`RetryScheduler`, ahora extraída a un `ConfirmedPublisher` común. El original recibe `basicAck`
**solo** cuando el broker confirma que la copia está en la cola. Si no lo confirma, se hace el
`basicNack(requeue=false)` de siempre: el mensaje llega por el DLX nativo, con `x-death` y sin
diagnóstico. El diagnóstico nunca es la causa de perder un mensaje.

| Header                                          | Contenido                                                                                                                       |
|-------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------|
| `x-death-reason`                                | `permanent` · `retries-exhausted` · `retry-unavailable`                                                                         |
| `x-exception-class`, `x-exception-message`      | De la **causa raíz**, que es la que explica (Jackson, Postgres…). La cadena se recorre a prueba de ciclos. Mensaje vacío si no tiene. |
| `x-stacktrace`                                  | Traza completa de la excepción que lanzó el consumidor; su primera línea nombra la de fuera.                                     |
| `x-original-exchange`, `x-original-routing-key` | Los graba el `RetryScheduler` en la copia del primer reintento. Si faltan, el exchange y la rk con que se recibió.               |
| `x-failed-at`, `x-retry-count`                  | `Instant` ISO-8601 en UTC · reintentos hechos.                                                                                  |

`x-stacktrace` y `x-exception-message` se cortan a 4 KB en UTF-8, sin partir caracteres. El
`Caused by` casi nunca cabe en la traza: los frames de la excepción de fuera llenan el tope antes, y
por eso la causa raíz tiene headers propios. Se conservan `message_id`, `type`, `traceparent` y el
cuerpo.

El historial del broker (`x-death`, `x-first-death-*`, `x-last-death-*`) **no** se copia.
RabbitMQ 4 descarta el `x-death` que publica un cliente. Se comprobó en `RetryAndDlqIT`: tras los
cuatro escalones, el mensaje solo conservaba el paso por el último. Copiar el resto dejaría un
`x-first-death-queue` sin el `x-death` que lo explica. Por lo mismo, la copia sale con el
`retryCount` de Spring a cero. Spring AMQP 3.2 lo deriva del `x-death` al recibir y lo publicaría
como header `retry-count`, así que diría 1 donde `x-retry-count` dice 4.

Si la espera del confirm se agota, el canal se aborta para que la caché de Spring no lo vuelva a
prestar con el confirm pendiente.

## Alternativas consideradas

### A — Solo el nack nativo

Es atómico: el broker mueve el mensaje en una operación y escribe `x-death` él mismo. Se descarta
porque el diagnóstico queda en el log de una réplica concreta y hay que correlacionar por
`message_id`. La DLQ no explica nada, y el replay de la 3.4 no sabría el destino original de un
mensaje que pasó por un escalón.

### B — Copia con headers y ack, con el nack nativo de respaldo

La elegida.

### C — Tabla `failed_message` en la BD de cada servicio

El diagnóstico se guarda por `message_id` en cada servicio. Se descarta porque la DLQ deja de
bastarse sola: la 3.4 tendría que cruzar el broker con cuatro BDs. Además, el diagnóstico de un
mensaje en la DLQ dependería de que exista su fila: otra escritura que puede fallar justo cuando
algo ya va mal.

## Consecuencias

**Positivas**

- Un peek de la DLQ dice qué falló, por qué y cuántas veces se reintentó, sin abrir logs.
- `x-death-reason` separa un mensaje roto de una dependencia que estuvo caída 12 minutos.
- La 3.4 puede republicar al destino real aunque el mensaje haya pasado por un escalón.
- Publicar con confirm queda en una sola clase, compartida por retry y DLQ.

**Negativas**

- **Se pierde la atomicidad.** Entre el confirm de la copia y el ack del original cabe una caída.
  El original se reentrega, se procesa otra vez y, si sigue fallando, deja una segunda copia. Un
  replay de ambas lo absorbe la idempotencia (ADR-003), pero la DLQ puede contar un mensaje dos veces.
- **El respaldo llega sin diagnóstico.** Si falla la copia, el mensaje entra por el DLX nativo sin
  headers. El peek de la 3.4 tiene que tolerar mensajes sin ellos.
- **El respaldo no cubre un binding de DLQ ausente.** Copia y nack nativo van al mismo exchange y
  routing key: si falta el binding, fallan los dos. Es la misma exposición que antes; por eso la
  topología está declarada en código.
- **La DLQ no trae ningún testigo escrito por el broker.** La copia la publica el código, y el
  broker no deja pasar el `x-death` de un cliente. Los tests que comprobaban el rechazo nativo
  pasan a usar otras pruebas. "Al primer intento" se comprueba con `x-retry-count=0`, que
  `RetryTierIT` contrasta entrega a entrega con `x-last-death-queue` (ese sí lo escribe el broker).
  "Pasó por los cuatro escalones" se comprueba con el tiempo transcurrido, que imponen los TTL.
- **Lo que esperaba en un escalón al desplegar no lleva `x-original-*`.** Si acaba en la DLQ dirá
  `orderflow.retry-return` y la cola de trabajo. Un replay a ese destino también funciona: llega
  solo a esa cola.
- **Republicar a `x-original-*` reparte el mensaje a todas las colas enlazadas a ese `type`**, no
  solo a la que falló. Las demás lo descartan como duplicado (ADR-003), pero es tráfico de más.
- **Ir a la DLQ cuesta una publicación con confirm.** Si el broker no responde, el hilo del
  consumidor espera hasta 5 s por copia. En `retry-unavailable` son dos esperas seguidas, la del
  escalón y la de la DLQ: hasta 10 s.
- **Una alarma del broker para también el consumo.** La copia sale por la misma conexión que usan
  los listeners. Con una alarma de memoria o disco, el broker bloquea la conexión que publica:
  `basicPublish` espera sin límite (los 5 s solo cubren el confirm) y los acks de esa conexión
  tampoco se leen. No se pierde nada, el servicio se para hasta que la alarma pasa. El outbox y
  los escalones ya tenían esta exposición; ahora la tiene también cada fallo permanente.

## Cuándo revisitar esta decisión

- **Cuando la DLQ muestre con frecuencia el mismo `message_id` dos veces.** Indica caídas entre
  confirm y ack.
- **Cuando aparezcan en la DLQ mensajes sin `x-death-reason`.** El respaldo está saltando: hay que
  mirar por qué falla la copia.
- **Cuando se pase a quorum queues con dead-lettering `at-least-once`**, si el diagnóstico puede
  viajar de otra forma.
- **Cuando una alarma de memoria o disco llegue a parar el consumo.** La salida es publicar por una
  conexión aparte (`usePublisherConnection`), y afecta también al outbox y a los escalones.

## Referencias

- `docs/PLAN.md` §2.5 (topología), §5.3 (reintentos, clasificación y DLQ)
- ADR-003 (idempotencia), que absorbe la copia duplicada y el reparto del replay
- ADR-010 (clasificación de errores), que decide qué es `permanent`
- ADR-005 (topología de retry), pendiente en la 3.9
