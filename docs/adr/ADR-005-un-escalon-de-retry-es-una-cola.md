# ADR-005 — Cada escalón de retry es una cola con TTL fijo, y el consumidor elige el escalón

- **Estado:** Aceptada
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S3, tarea 3.9 de `docs/PLAN.md` §10. Registra la topología implementada
  en la 3.2.
- **Requisitos que atiende:** RF-07, RF-08

## Contexto

El invariante 8 manda los fallos transitorios a un escalón de retry (ADR-010), y el 3 prohíbe el
`requeue`: un mensaje rechazado no vuelve a su cola. Hace falta un sitio donde el mensaje espere y
un camino de vuelta, y las colas clásicas de RabbitMQ no traen ninguno de serie.

Las restricciones reales:

- **Los fallos transitorios duran desde milisegundos hasta minutos.** Un cerrojo de Postgres o una
  carrera en un `UNIQUE` se resuelven en el intento siguiente (ADR-010, ADR-016). Un gateway con el
  circuito abierto necesita al menos 10 s (`wait-duration-in-open-state`, ADR-014). Un servicio o
  el broker que reinician tardan minutos (ADR-018).
- **Varias colas reciben el mismo evento.** `inventory.reserved.v1` llega a
  `q.payment.inventory-reserved` y a `q.order.saga`. Si falla en una, el reintento no puede llegar
  a la otra, que ya lo procesó.
- **El broker es RabbitMQ 4.3** (`rabbitmq:4.3-management-alpine`), con un nodo y colas clásicas
  durables (ADR-001). Spring AMQP 3.2, el de Boot 3.5, habla AMQP 0.9.1.
- **RabbitMQ solo hace dead-letter de un mensaje expirado cuando llega a la cabeza de la cola**, en
  colas clásicas y en quorum.

## Decisión

Cada cola de trabajo tiene **una cola por escalón**, con el TTL en el nombre:

```
q.<cola>.retry.5s    x-message-ttl=5000     DLX orderflow.retry-return, rk=q.<cola>
q.<cola>.retry.30s   x-message-ttl=30000    idem
q.<cola>.retry.2m    x-message-ttl=120000   idem
q.<cola>.retry.10m   x-message-ttl=600000   idem
```

- **El consumidor elige el escalón.** Ante un fallo transitorio, `RetryScheduler` lee
  `x-retry-count` y publica una copia en `orderflow.retry` (direct), con la cola del escalón como
  routing key y la cuenta más uno. `ManualAckDispatcher` confirma el original **solo** si el broker
  confirma la copia (confirm + `mandatory`, `PERSISTENT`). Si no, el original va a la DLQ con
  `retry-unavailable` (ADR-012).
- **El broker la devuelve.** Al vencer el TTL, la cola del escalón hace dead-letter a
  `orderflow.retry-return` con la cola de trabajo como routing key. La copia vuelve **solo** a la
  cola que falló, no a `orderflow.events`.
- **La cuenta viaja en el mensaje** (`x-retry-count`): sobrevive a reinicios y vale entre réplicas.
  Si un mensaje que ya pasó por todos los escalones vuelve a fallar, va a la DLQ con
  `retries-exhausted`.
- **Los tiempos son configuración compartida** (`orderflow.retry.tiers`). Por defecto son 5 s,
  30 s, 2 min y 10 min, 12 min 35 s en total, y el perfil `it` usa de 100 a 400 ms. Los cuatro
  servicios usan los mismos, porque cualquiera declara la topología entera al arrancar.
- **Colas clásicas durables**, como el resto de la topología. Con cuatro colas de trabajo salen
  24 colas (4 de trabajo, 4 DLQ y 16 escalones) y 4 exchanges.

## Alternativas consideradas

### A — Una sola cola de retry con TTL por mensaje

Cada copia llevaría su `expiration` (5 s, 30 s…) y todas esperarían en la misma cola. Se descarta
por el bloqueo en cabeza (*head-of-line blocking*): el broker solo hace dead-letter de lo que
expira en la cabeza, así que una copia de 5 s detrás de una de 10 min espera 10 min.

### B — Una sola cola de espera alimentada por el DLX de la cola de trabajo

Es el patrón más corto: `basicNack(requeue=false)`, el DLX de la cola de trabajo lleva el mensaje
a una cola de espera con TTL, y de ahí vuelve. El broker lo hace todo, sin copias ni confirms. Se
descarta porque no hay backoff: una cola tiene un solo DLX, así que todos los intentos esperan lo
mismo. Un plazo que cubra un reinicio de minutos hace esperar minutos a un cerrojo de 200 ms, y uno
corto agota los intentos antes de que vuelva el gateway. Además, el DLX de la cola de trabajo ya
es el respaldo de la DLQ (ADR-012).

### C — Plugin `rabbitmq_delayed_message_exchange`

Un exchange que retiene cada mensaje el tiempo que diga su header `x-delay`. Daría backoff por
mensaje, con jitter, en un solo exchange. El plan lo descartó por depender de un plugin y por
perder la profundidad por escalón en las métricas. Hoy hay un motivo que cierra la discusión: el
repositorio del plugin está archivado desde el 24 de septiembre de 2026. Su README dice que guarda
los mensajes en Mnesia, y Mnesia se eliminó de RabbitMQ durante el desarrollo de la 4.3.0, así que
no es una opción en la versión del repo. Tampoco soporta `mandatory`, que es lo que hoy detecta una
copia sin cola de destino.

### D — El *delayed retry* nativo de las quorum queues (RabbitMQ 4.3)

Desde la 4.3, una quorum queue puede retener un mensaje devuelto durante
`min(delayed-retry-min × delivery-count, delayed-retry-max)` antes de volver a entregarlo. Al pasar
el `delivery-limit` (20 por defecto), lo manda al DLX. Esto quitaría el `RetryScheduler`, los dos
exchanges de retry y las 16 colas de escalón, y con ellos la ventana de duplicado entre el confirm
y el ack.

Es la alternativa más seria, y no se evaluó en la 3.2 porque el plan es de agosto y no la
contemplaba. Evaluada ahora, se mantiene la decisión por cuatro motivos:

- **Exige quorum queues.** Los argumentos de una cola durable no se pueden cambiar. Pasar las
  cuatro colas de trabajo a quorum es crear colas nuevas y vaciar las viejas, que tienen mensajes
  dentro.
- **El backoff es lineal.** Con 5 s de mínimo, los cuatro primeros reintentos esperan 5, 10, 15 y
  20 s. Para cubrir los mismos 12 min 35 s harían falta 17 intentos en vez de 4, cada uno con su
  transacción. Fijar el retraso de cada mensaje (`x-opt-delivery-time`) solo se puede desde el
  desenlace `modified` de AMQP 1.0, y el repo usa 0.9.1.
- **Choca con el invariante 3.** El retraso se aplica a mensajes que el consumidor devuelve a la
  cola (`requeue=true`), y el invariante prohíbe justo eso. El `delivery-limit` evita el bucle
  infinito que motivó el invariante, pero habría que reescribirlo.
- **La espera deja de verse por escalón.** Lo retenido está dentro de la cola de trabajo, y ya no
  hay una cola `retry.10m` cuya profundidad diga cuántos mensajes llevan tres fallos.

### E — Reintentar dentro del consumidor (`RetryInterceptor` de Spring AMQP o `Retry` de Resilience4j)

El hilo del listener esperaría entre intentos, con el mensaje sin confirmar. Se descarta porque una
espera de minutos bloquea el hilo y deja parados los demás mensajes de su `prefetch`. Además, la
cuenta se perdería al reiniciar, y un reinicio del servicio es uno de los fallos que hay que
cubrir.

## Consecuencias

**Positivas**

- **No hay bloqueo en cabeza.** Cada escalón tiene un TTL uniforme, así que los mensajes salen en
  el mismo orden en que entraron.
- **La profundidad de cada escalón es una métrica gratis** en `rabbitmq_prometheus`: dice cuántos
  mensajes llevan uno, dos, tres o cuatro fallos, al lado de `orderflow.messages.retry{consumer, tier}`.
- **La vuelta por `orderflow.retry-return` solo llega a la cola que falló.** Los demás
  consumidores del mismo evento no lo vuelven a ver.
- **Funciona con cualquier RabbitMQ y sin plugins**, y la topología se declara en código con
  tests que la comprueban (`OrderflowTopologyIT`, `RetryTierIT`).

**Negativas**

- **El backoff tiene cuatro esperas fijas y no tiene jitter.** Los mensajes que fallan juntos
  vuelven juntos. Lo que protege al gateway de esa avalancha es el circuit breaker (ADR-014), no el
  retry.
- **El TTL es la espera mínima, no la máxima.** Al volver, la copia se pone a la cola detrás de lo
  que haya en la cola de trabajo. Si la cola está atascada, un escalón de 5 s puede tardar mucho
  más.
- **Hay una ventana de duplicado.** Si el proceso muere entre el confirm de la copia y el ack del
  original, el mensaje queda dos veces: en el escalón y en la cola de trabajo. La idempotencia
  absorbe el duplicado (ADR-003).
- **La vuelta del escalón es *at-most-once*.** En colas clásicas, el broker hace el dead-letter
  sin confirm interno. Si al vencer el TTL no existiera la cola de trabajo, la copia se perdería
  sin rastro. Solo pasa si alguien la borra a mano, porque cualquier servicio la vuelve a declarar
  al arrancar.
- **Cambiar un tiempo deja colas huérfanas.** Otro TTL es otra cola. La vieja se vacía sola, pero
  hay que borrarla a mano.
- **Cada cola de trabajo nueva suma seis colas:** ella, su DLQ y cuatro escalones.
- **La escalera dura más que el timeout de saga:** 12 min 35 s frente a 2 min. En la saga, los
  dos últimos escalones ya no salvan la orden: solo hacen que el efecto llegue tarde y haya que
  compensarlo (ADR-016, ADR-017).
- **Las colas clásicas no se replican.** Con un nodo da igual. En un cluster, lo que esperara en un
  escalón de un nodo caído no volvería hasta que volviera el nodo.

**Corrección.** ADR-001 y el plan (§2.5) decían que las quorum queues no soportan TTL por mensaje.
Sí lo soportan desde RabbitMQ 3.10. No cambia la decisión, porque los escalones usan TTL por cola,
que encaja igual con quorum queues. Los dos documentos quedan corregidos en esta tarea.

## Cuándo revisitar esta decisión

- **Cuando las colas de trabajo pasen a quorum**, por un cluster de varios nodos o por el
  dead-lettering *at-least-once* que menciona ADR-012. Antes de migrar los escalones hay que
  comparar con la alternativa D y con el retraso de entrega de las quorum queues de la 4.4.
- **Cuando las métricas del gateway o de Postgres muestren picos al vencer un escalón.** Eso pide
  jitter, y con escalones fijos no lo hay.
- **Cuando un fallo transitorio habitual dure más de 12 min 35 s.** Se nota en que las DLQ se
  llenan de `retries-exhausted` que el replay arregla sin cambiar nada.

## Referencias

- `docs/PLAN.md` §2.5 (topología), §5.3 (reintentos, clasificación y DLQ)
- ADR-001 (RabbitMQ), ADR-003 (idempotencia), ADR-010 (clasificación de errores), ADR-012 (DLQ con
  diagnóstico), ADR-014 (circuit breaker), ADR-016 (timeout de saga)
- RabbitMQ 4.3, TTL y expiración: https://www.rabbitmq.com/docs/4.3/ttl
- RabbitMQ 4.3, quorum queues (*delayed retry*): https://www.rabbitmq.com/docs/4.3/quorum-queues
- RabbitMQ 4.3, dead-lettering (*at-most-once* en clásicas): https://www.rabbitmq.com/docs/4.3/dlx
- Plugin archivado: https://github.com/rabbitmq/rabbitmq-delayed-message-exchange
