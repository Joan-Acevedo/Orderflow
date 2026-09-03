# ADR-003 — Deduplicamos en el consumidor por `(consumer_name, message_id)`, en la misma transacción que el efecto

- **Estado:** Aceptada
- **Fecha:** 2026-09-03
- **Contexto del sprint:** S2, tarea 2.8 de `docs/PLAN.md` §10 (implementado en 2.1, probado en 2.6)
- **Requisitos que atiende:** RF-06, RNF-02

## Contexto

ADR-002 eligió *at-least-once* a conciencia: si el publisher confirm no llega, la fila del outbox
sigue pendiente y el evento se vuelve a publicar. Los duplicados no son una anomalía del sistema,
son **la mitad del contrato que ese ADR firmó**. Esta es la otra mitad, y sin ella el outbox es un
generador de efectos repetidos.

Las fuentes de duplicado son dos, y ninguna se puede eliminar:

- **El publicador del outbox.** Publica, se pierde el confirm, la fila queda sin marcar, se
  reenvía. Es el comportamiento correcto: la alternativa —marcar antes de confirmar— pierde
  eventos.
- **El broker.** Con `acknowledge-mode: manual` (invariante 3), un consumidor que muere después de
  comitear y antes del `basicAck` provoca reentrega al cerrarse el canal. Es justo el orden que el
  `ManualAckDispatcher` impone a propósito, porque el orden contrario pierde el mensaje.

Además, el efecto que hay que proteger **no es idempotente por naturaleza**. Reservar stock es
`available = available - qty`: aplicarlo dos veces descuenta el doble, y el `CHECK (available >= 0)`
solo avisa cuando ya es tarde. Cobrar es peor: dos filas en `payment` son dos cobros.

Y hay tres consumidores distintos que reciben eventos solapados —`q.order.saga` está enlazada con
comodines a `inventory.#` y `payment.#`—, así que el mecanismo tiene que ser **uno**, no tres
`try/catch` parecidos que se van separando con el tiempo.

## Decisión

Todo listener pasa por `IdempotentHandler`. La clave de deduplicación es el par
**`(consumer_name, message_id)`**, donde `message_id` es el `id` del sobre CloudEvents —un ULID que
viaja también como `message_id` de AMQP—, y la marca se escribe con
`INSERT INTO processed_message … ON CONFLICT DO NOTHING` **en la misma transacción que el efecto de
negocio**. Si el `INSERT` no inserta, el mensaje ya se procesó: se hace ack sin efecto y se cuenta
en `orderflow.messages.processed{result="duplicate"}`.

La clave lleva `consumer_name` porque el mismo evento lo consumen varios servicios y cada uno tiene
que procesarlo una vez: deduplicar solo por `message_id` haría que el primero en llegar dejara sin
efecto a los demás.

Como **segunda capa**, cada efecto lleva su restricción de unicidad de negocio
(`stock_reservation.order_id UNIQUE`, `payment.order_id UNIQUE`).

## Alternativas consideradas

### A — Idempotencia natural del efecto

Escribir cada efecto como una operación intrínsecamente repetible (`UPSERT`, asignaciones absolutas
en vez de incrementos). Es la solución más limpia cuando se puede aplicar, y de hecho es lo que hace
la máquina de estados de la orden: pasar a `CONFIRMED` dos veces no hace daño.

Se descarta como mecanismo **general** porque no cubre el caso que importa. La reserva de stock es
un decremento sobre el valor actual, no una asignación; para volverla idempotente habría que
guardar de todos modos qué mensaje la provocó, que es exactamente `processed_message` con otro
nombre y sin métrica.

### B — Deduplicación en el broker (`rabbitmq_message_deduplication`)

Un plugin descarta en el exchange los mensajes con la misma cabecera dentro de una ventana. Se
descarta por dos motivos, y el segundo es el grave: añade una dependencia de plugin a un broker que
el proyecto quiere poder borrar y reconstruir desde código, y sobre todo **saca la garantía de la
transacción**. Un mensaje que el broker descarta por duplicado es un mensaje cuyo efecto quizá nunca
comiteó —el consumidor pudo morir antes—, y entonces el descarte no es deduplicación sino pérdida.
La marca tiene que vivir donde vive el efecto.

### C — Marcar y ejecutar en transacciones separadas

Se descarta porque **no hay orden que funcione**. Marcar primero y ejecutar después pierde el
mensaje si el proceso muere en medio: la marca dice "hecho" y el efecto no ocurrió. Ejecutar primero
y marcar después lo duplica en la misma ventana. Solo desaparece la ventana si ambas cosas comitean
juntas, que es la decisión.

### D — Deduplicar por clave de negocio en vez de por `message_id`

Preguntar "¿ya existe reserva para esta orden?" antes de reservar. Se descarta como mecanismo
primario, no porque esté mal —está en el código, es la segunda capa— sino porque **no generaliza**:
cada agregado necesitaría su propia regla, y el consumidor de la saga recibe varios eventos
legítimamente distintos sobre la misma orden (`inventory.reserved` y `payment.succeeded` no son
duplicados entre sí). Sobre `message_id`, la regla es una y vale para los cuatro servicios.

### E — Marcas en memoria o en Redis

Un `Set` con ventana temporal, o un `SETNX` con TTL. Se descarta porque no es transaccional con el
efecto: entre el `SETNX` y el commit hay ventana, un reinicio pierde las marcas y un Redis caído
convierte la garantía en "probablemente". Además añade un almacén más a un sistema que ya tiene una
base por servicio donde la marca cabe gratis.

## Consecuencias

**Positivas**

- **Está probado, no argumentado.** `DuplicateDeliveryIT` suelta 50 entregas del mismo `message_id`
  en paralelo contra un consumidor con concurrencia real: queda **una** `stock_reservation`, **un**
  `inventory.reserved.v1` en el outbox, el stock descontado **una** vez, 49 duplicados en la métrica
  y la DLQ vacía.
- **La exclusión la arbitra Postgres.** Con dos entregas simultáneas, el segundo `INSERT` se bloquea
  en la fila que el primero no ha comiteado y al liberarse inserta cero filas. Un `SELECT` previo en
  Java seguido de `INSERT` sería una carrera de manual.
- **Un duplicado no es un error.** Se hace ack y se sigue. Nada llega a la DLQ por estar repetido,
  así que la DLQ mide lo que debe medir: mensajes que el sistema no supo procesar.
- **La tasa de duplicados es observable** por consumidor. Si un día se dispara, es señal de que algo
  aguas arriba reenvía de más, y se ve antes de que nadie se queje.

**Negativas**

- **Una escritura extra por cada mensaje**, sea duplicado o no. El camino feliz paga un `INSERT` que
  no aporta nada al negocio; es el precio fijo de la garantía.
- **Contención en la clave primaria ante entregas concurrentes del mismo mensaje.** Los duplicados
  se serializan esperando al commit del primero. Con `prefetch: 10` y `concurrency: 2-8` es
  invisible hoy, pero es el mismo mecanismo que en una tormenta de reentregas convertiría el
  consumo en secuencial.
- **`processed_message` crece con cada mensaje procesado y hoy nada la vacía.**
  `ProcessedMessageStore.purgeOlderThan` existe y tiene test, pero **ningún job la llama**: la
  retención de 30 días de §4.2 es una intención, no un hecho. Es deuda consciente y hay que decirlo,
  porque además purgar demasiado pronto reabre la ventana de duplicados que la tabla cierra.
- **Solo vale si el efecto es transaccional en la misma base.** El primer consumidor que rompa esa
  condición será `notification-service` (tarea 4.4): enviar un correo no puede ser atómico con la
  marca, así que ese consumidor declarará *at-least-once* en el envío y deduplicará por
  `(order_id, notification_type)`, aceptando la ventana de un correo repetido. La garantía deja de
  ser uniforme y pasa a documentarse por consumidor.
- **Depende de que el productor ponga `message_id`.** Sin él, `handle` lanza en vez de procesar sin
  deduplicar; es lo correcto —un fallo permanente que no mejora reintentándose— pero significa que
  un productor externo que lo omita acaba en la DLQ, no procesado a ciegas.
- **No atrapa el mismo hecho reemitido con otro `message_id`.** Si un evento se volviera a generar
  como fila nueva del outbox, llevaría un ULID distinto y `processed_message` lo vería como nuevo.
  De ahí que los `UNIQUE (order_id)` de `stock_reservation` y `payment` no sean redundantes: son la
  red que atrapa justo lo que la primera capa no puede ver.

## Cuándo revisitar esta decisión

- **Cuando `processed_message` degrade por tamaño.** Primero implementar la purga por retención que
  hoy no corre; si con ella no basta, particionar por rango de `processed_at`.
- **Cuando aparezca un consumidor cuyo efecto no sea transaccional en su propia base** —el primero
  será `notification-service` en 4.4—. Ahí la garantía deja de ser uniforme y este ADR necesita una
  sección por consumidor, o un ADR aparte.
- **Cuando la contención de la PK se note en el p95 del consumo.** Sería señal de que el volumen de
  reentregas dejó de ser excepcional, y entonces el problema real está aguas arriba, no aquí.

## Referencias

- `docs/PLAN.md` §4.2 (DDL de `processed_message`), §5.2 (el mecanismo), §7.2 (`DuplicateDeliveryIT`)
- ADR-002 (outbox y `SKIP LOCKED`), que es la otra mitad del contrato at-least-once
- ADR-006 (semántica de entrega), donde se documenta por qué no se promete exactly-once
