# ADR-010 — Un clasificador central decide si un fallo se reintenta, y ante la duda es transitorio

- **Estado:** Aceptada
- **Fecha:** 2026-12-15
- **Contexto del sprint:** S3, tarea 3.1 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-07

## Contexto

Hasta la 2.5, el `ManualAckDispatcher` manda a la DLQ cualquier excepción, sin mirar cuál es. Un
JSON roto y un bloqueo de Postgres que se resuelve solo en 200 ms acaban en el mismo sitio. El
invariante 8 pide distinguirlos: `Transient` → escalón de retry, `Permanent` → DLQ inmediata.

Hay tres restricciones que condicionan cómo hacerlo:

- **El rollback depende de la excepción.** `IdempotentHandler` ejecuta el efecto y la marca de
  `processed_message` en una sola transacción, y solo la revierte si el efecto **lanza**.
- **Equivocarse no cuesta lo mismo en los dos sentidos.** Un permanente tratado como transitorio
  recorre los cuatro escalones (5 s + 30 s + 2 min + 10 min = 12 min 35 s) y acaba en la DLQ igual.
  Un transitorio tratado como permanente deja una orden parada hasta que alguien mire la DLQ.
- **Los escalones de retry no existen hasta la 3.2.** En la 3.1 se decide la clase del fallo, pero
  las dos clases siguen yendo a la DLQ.

## Decisión

El `ManualAckDispatcher` captura la excepción del consumidor y un `ErrorClassifier` compartido la
traduce a un `ProcessingOutcome`. Son **permanentes**, en cualquier punto de la cadena de causas:

- `JacksonException`: JSON malformado, o un evento que no cumple las reglas de su record.
- `IllegalArgumentException`: una validación que ese mismo mensaje no pasará nunca. Incluye el
  mensaje sin `message_id` y el cuerpo JSON `null`, que Jackson lee sin dar error.
- `PermanentProcessingException`: el consumidor sabe que reintentar no sirve, por ejemplo con un
  tipo de evento desconocido en una cola que no usa comodines.

**Todo lo demás es transitorio**, incluidas las excepciones que nadie ha previsto.

El timeout del gateway de pago **no cambia en esta tarea**: sigue emitiendo `payment.failed.v1` con
`retriable=true`. Pasará a tratarse como transitorio en la 3.2, junto con los escalones.

## Alternativas consideradas

### A — Que cada consumidor devuelva el `ProcessingOutcome`

El tipo de retorno obligaría a cada consumidor a pensar en sus fallos. Se descarta porque rompe la
idempotencia: devolver `Transient` es terminar **sin lanzar**, así que `IdempotentHandler`
comitearía la marca. El reintento encontraría el mensaje como ya procesado, haría ack y el evento
se perdería sin dejar rastro.

### B — Ante la duda, permanente

Lo desconocido va a la DLQ y se ve al instante; solo se reintenta una lista cerrada de excepciones.
Es atractivo porque un `NullPointerException` no mejora esperando. Se descarta por el coste
asimétrico del contexto: la lista de fallos transitorios de Postgres, RabbitMQ y Spring es larga y
olvidar uno deja órdenes paradas. La de permanentes es corta y la controla este repo. Reintentar de
más está acotado a cuatro intentos y es seguro, porque el consumidor es idempotente (ADR-003).

El caso que lo ilustra es la violación de `UNIQUE (order_id)` entre dos entregas con `message_id`
distinto. Parece permanente, pero al reintentar el servicio ve que la fila ya existe y hace ack.

### C — Que cada servicio declare sus excepciones

Una lista por servicio, o subclases propias. Se descarta porque casi todos los fallos transitorios
vienen de infraestructura común y serían tres listas iguales que se irían separando. Para lo que
solo sabe un servicio ya está `PermanentProcessingException`.

### D — Cambiar ya el timeout del gateway

Lanzar una excepción transitoria en lugar de emitir `payment.failed.v1`. Es el destino final, pero
hoy el mensaje iría a la DLQ sin evento de salida, y la orden quedaría en `INVENTORY_RESERVED` con
el stock apartado hasta que exista el timeout de saga (3.7). Es el mismo criterio de ADR-009: no
depender de un retry que todavía no está.

## Consecuencias

**Positivas**

- La política de fallos vive en una clase sin Spring, con tests unitarios.
- `orderflow.messages.failures{consumer, kind}` separa los mensajes rotos de los problemas de
  infraestructura. Una subida de `permanent` apunta a un productor; una de `transient`, a la
  plataforma o a un bug sin clasificar, y la excepción del log dice cuál de los dos.
- La 3.2 no tiene que volver a decidir nada: cambia lo que hace el dispatcher con `Transient` y
  hace que `ChargePaymentService` lance ante un timeout del gateway en vez de emitir el evento.

**Negativas**

- **Un bug determinista tarda en verse.** Con los escalones activos, un `NullPointerException`
  llegará a la DLQ 12 min 35 s después del primer fallo. Hasta entonces solo se ve en el log y en
  la métrica.
- **`IllegalArgumentException` pasa a tener significado.** Si una librería la lanzara por un
  problema pasajero, el mensaje iría a la DLQ sin reintento. Quien la use en un consumidor está
  diciendo "este mensaje no sirve", aunque no lo sepa.
- **La saga no detecta tipos desconocidos.** `q.order.saga` está enlazada con comodines y descarta
  con ack lo que no conoce, para que un evento nuevo en otro servicio no dispare alertas aquí. Una
  errata en el tipo de un evento de inventario o de pagos se perdería con una línea de log.
- **Durante la 3.1 la clase no cambia el destino.** Solo se ve en el log y en la métrica.

## Cuándo revisitar esta decisión

- **Cuando aparezca en la DLQ un mensaje que agotó los cuatro escalones por un fallo determinista.**
  Su excepción es candidata a entrar en la lista de permanentes.
- **Cuando un replay manual de un mensaje clasificado como permanente funcione sin cambiar nada.**
  Significa que la regla que lo clasificó es demasiado amplia.

## Referencias

- `docs/PLAN.md` §5.3 (reintentos, clasificación y DLQ), §8.2 (métricas)
- ADR-003 (idempotencia del consumidor), que es lo que hace seguro reintentar de más
- ADR-009 (contexto de saga), por el criterio de no depender de un retry que aún no existe
