# ADR-002 — Publicamos con outbox transaccional y lo drenamos con `FOR UPDATE SKIP LOCKED`

- **Estado:** Aceptada
- **Fecha:** 2026-08-26
- **Contexto del sprint:** S1, tarea 1.10 de `docs/PLAN.md` §10 (implementado en 1.6)
- **Requisitos que atiende:** RF-02, RF-03, RNF-01

## Contexto

La base de datos y el broker **no comparten transacción**. Al crear una orden hay que hacer dos
escrituras en sistemas distintos y solo una puede ser transaccional, así que sin un mecanismo
explícito solo quedan dos formas de equivocarse:

- Publicar **dentro** del `@Transactional`: si la transacción hace rollback, el evento ya salió y
  el resto del sistema reserva stock para una orden que no existe.
- Publicar **después** del commit: si el proceso muere entre el commit y el `send`, la orden existe
  y su evento no se publicará nunca. Nadie se entera, porque no queda rastro del evento perdido.

Este segundo caso es exactamente el fallo que el repo se propone demostrar resuelto (RNF-01), así
que el mecanismo tiene que hacerlo imposible, no improbable.

Además el publicador debe poder correr en **varias instancias** (RF-03) sin que dos publiquen la
misma fila y sin que una instancia lenta bloquee a las demás.

## Decisión

El evento se escribe como fila en `outbox_event` **en la misma transacción** que el efecto de
negocio, y un publicador aparte lo envía al broker. El publicador toma su lote con
`SELECT … WHERE published_at IS NULL AND next_attempt_at <= now() ORDER BY created_at LIMIT ?
FOR UPDATE SKIP LOCKED`, publica con **publisher confirms** y solo entonces marca `published_at`.
La semántica resultante es **at-least-once**, y la duplicación la absorbe la idempotencia del
consumidor.

`OutboxAppender` exige transacción activa y lanza si no la hay: el invariante se verifica en
tiempo de ejecución, no por convención.

## Alternativas consideradas

### A — Transacción distribuida (2PC / XA)

Sería la solución "correcta" de manual. Se descarta porque RabbitMQ no ofrece un coordinador XA
real y porque el coste operativo de un coordinador de dos fases no tiene ninguna relación con el
valor que aporta a este proyecto. Además el 2PC bloquea recursos durante la fase de preparación,
lo que empeora justo el caso que más importa: el broker caído.

### B — CDC con Debezium leyendo el WAL

Técnicamente superior en latencia y sin necesidad de que la aplicación colabore. Se descarta
porque añade Kafka Connect a una infraestructura que ya tiene 7 contenedores, y porque el objetivo
es **mostrar el patrón**, no operar Debezium. Queda como evolución documentada.

### C — Publicar en `@TransactionalEventListener(AFTER_COMMIT)`

Es lo que mucha gente llama "outbox" sin serlo. Se descarta porque no resuelve nada: si el proceso
muere entre el commit y la publicación, el evento desaparece sin dejar rastro. Es literalmente el
bug que este ADR existe para eliminar.

### D — Outbox con un único publicador (sin `SKIP LOCKED`)

Más simple y además conserva el orden global. Se descarta porque no escala horizontalmente y
porque un publicador atascado en un `waitForConfirms` detiene la publicación de todo el sistema:
con `SKIP LOCKED`, las filas bloqueadas por una instancia lenta las toma otra.

## Consecuencias

**Positivas**

- La atomicidad es verificable y está verificada: `OutboxAtomicityIT` crea una orden con el broker
  parado, comprueba que el POST responde 201 y que el evento queda pendiente, levanta el broker y
  observa que drena solo.
- N instancias del publicador reparten lotes disjuntos sin coordinación externa. Medido con dos
  publicadores concurrentes y 60 eventos: cada uno llegó exactamente una vez.
- La tabla es un registro de auditoría: `attempts` y `last_error` dicen por qué un evento no salió,
  que es la información que en la publicación directa simplemente no existe.

**Negativas**

- **`SKIP LOCKED` rompe el orden estricto entre eventos del mismo agregado.** Dos publicadores
  pueden enviar eventos de la misma orden en orden invertido. Es aceptable solo porque los
  consumidores toleran desorden (§4.4); si dejaran de tolerarlo, este ADR se cae. Salida conocida:
  un único publicador, o particionar el lote por `hash(aggregate_id)`.
- **Puede haber duplicados y no es un defecto, es el contrato.** Si el confirm se pierde tras
  publicar, la fila sigue pendiente y se reenvía. Eso obliga a que **todo** consumidor sea
  idempotente, sin excepción: la garantía es at-least-once, nunca exactly-once (que end-to-end no
  existe).
- **Latencia añadida igual al intervalo de sondeo** (200 ms por defecto). Para bajarla habría que
  usar `LISTEN/NOTIFY`, que es complejidad adicional que hoy no se paga.
- **El publicador mantiene una transacción abierta mientras publica el lote.** Con el broker caído,
  el peor caso serían `batch-size` × `confirm-timeout` (100 × 5 s ≈ 8 min) reteniendo una conexión
  del mismo pool que atiende el tráfico HTTP. Se mitigó cortando el lote en el primer confirm
  fallido: si el broker no confirma uno, no confirmará los 99 siguientes.
- **La tabla crece indefinidamente.** Las filas publicadas no se borran todavía; hace falta un job
  de limpieza que hoy no existe.

## Cuándo revisitar esta decisión

- Cuando `orderflow.outbox.lag.seconds` p95 supere **5 s** de forma sostenida: ahí toca subir el
  número de publicadores, bajar el intervalo o pasar a `LISTEN/NOTIFY`.
- Cuando aparezca un consumidor que **no** pueda tolerar desorden: entonces hay que elegir entre
  perder paralelismo o particionar por agregado.
- Cuando la tabla supere un tamaño que degrade el índice parcial `idx_outbox_pending`.

## Referencias

- `docs/PLAN.md` §5.1 (detalle del mecanismo), §4.1 (DDL), §7.2 (los tests que lo prueban)
- ADR-003 (idempotencia del consumidor), que es la otra mitad del contrato at-least-once
- ADR-006 (semántica de entrega), donde se documenta por qué no se promete exactly-once
