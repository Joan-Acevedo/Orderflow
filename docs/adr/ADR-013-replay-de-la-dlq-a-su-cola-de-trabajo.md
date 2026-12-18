# ADR-013 — El replay de la DLQ devuelve cada mensaje solo a su cola de trabajo, y el peek lo lee por la API de management sin consumirlo

- **Estado:** Aceptada
- **Fecha:** 2026-12-18
- **Contexto del sprint:** S3, tarea 3.4 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-10

## Contexto

Las DLQ no tienen consumidor (PLAN §5.3): lo que llega se acumula y se ve en métricas. Sin una vía
para mirarlo y devolverlo, un mensaje en la DLQ solo se puede borrar a mano en la UI de
management. ADR-011 cuenta con este replay: un evento adelantado cuyo predecesor tarda más de
12 min 35 s acaba en la DLQ y tiene que poder reprocesarse.

A una `q.<cola>.dlq` llegan tres clases de mensaje (ADR-012):

- **Copia con diagnóstico** (`permanent`, `retries-exhausted`, `retry-unavailable`). Trae
  `x-original-exchange` y `x-original-routing-key`.
- **Respaldo del DLX nativo**, cuando la copia no quedó a salvo. Trae `x-death`, pero no
  `x-original-*`.
- **Lo que esperaba en un escalón al desplegar la 3.3.** Su `x-original-*` dice
  `orderflow.retry-return` y la cola de trabajo.

El plan decía "republicar al exchange y la routing key originales". `orderflow.events` es un topic
exchange, y varios consumidores escuchan el mismo `type`. Por ejemplo, `payment.failed.v1` lo
reciben `q.inventory.order-created` y `q.order.saga`. La idempotencia deduplica por
`(consumer_name, message_id)` (ADR-003), así que solo descarta el replay en los consumidores que
**ya** procesaron el mensaje. Uno que lo tenga esperando en un escalón, o en su propia DLQ, lo
procesaría en ese momento aunque nadie lo haya pedido.

Hoy solo `order-service` expone HTTP. `inventory-service` y `payment-service` son consumidores
puros.

## Decisión

**Replay:** `POST /api/v1/admin/dlq/{queue}/replay?count=n`. Para cada mensaje:

1. `basicGet(autoAck=false)` sobre la DLQ.
2. Se publica una copia en `orderflow.retry-return` con la routing key `q.<cola>`, que sale del
   nombre de la DLQ. Se publica con confirm + `mandatory`, por el `ConfirmedPublisher` de ADR-012.
3. `basicAck` solo cuando el broker confirma que la copia está en la cola de trabajo.

Si no lo confirma, el mensaje recibe `basicNack(requeue=true)` y vuelve a la DLQ. El bucle se para
y la respuesta es un 503 con los `message_id` ya republicados. Si el canal falla a medias, se aborta
(el broker devuelve a la DLQ lo que quedara sin ack) y la respuesta es el mismo 503. `count` vale 1
por defecto y 100 como máximo.

| En la copia | Por qué |
|---|---|
| Sin `x-death-reason`, `x-exception-*`, `x-stacktrace`, `x-failed-at` | Si vuelve a fallar, el `DeadLetterPublisher` escribe un diagnóstico nuevo. Si no falla, ese diagnóstico ya no describe nada. |
| Sin `x-death`, `x-first-death-*`, `x-last-death-*` | Historial del broker: RabbitMQ 4 descarta el que publica un cliente. |
| `x-retry-count = 0` | Recorre los cuatro escalones otra vez: el replay es una oportunidad nueva, no la quinta. |
| `x-replayed-at` | `Instant` ISO-8601 en UTC. Si vuelve a la DLQ, se ve que ya se reprocesó una vez. |
| Conserva `message_id`, `type`, `traceparent`, `x-original-*` y el cuerpo | `message_id` es la clave de la idempotencia; `x-original-*` queda como diagnóstico. |

**Peek:** `GET /api/v1/admin/dlq/{queue}?limit=n` llama a
`POST /api/queues/{vhost}/{queue}/get` de la API HTTP de management con
`ackmode=ack_requeue_true` y `encoding=auto`. `limit` vale 10 por defecto y 100 como máximo.
Devuelve, en el orden de la cola, `message_id`, `type`, `x-death-reason` (null en los mensajes del
respaldo nativo), todos los headers y el payload con su encoding.

Las dos operaciones solo aceptan nombres terminados en `.dlq` (400 si no). Una cola que no existe
da 404. El mecanismo (`DeadLetterBrowser`, `DeadLetterReplayer`) vive en `common-messaging`,
desactivado por defecto (`orderflow.dlq.admin.enabled`). El endpoint vive en `order-service`, que
administra las DLQ de los cuatro servicios.

## Alternativas consideradas

### Destino del replay

#### A — Exchange y routing key originales (`x-original-*`)

Era lo que decía el plan, y la 3.3 grabó `x-original-*` en parte para esto. El replay entraría como
una publicación nueva y seguiría los bindings vigentes. Se descarta porque llega a todas las colas
enlazadas a ese `type`, no solo a la que falló. Reprocesar un `payment.failed.v1` de la DLQ de la
saga haría que `inventory-service` liberase stock si aún no lo había hecho (cuando llegue la
compensación de la 3.6). Ese efecto no lo pidió nadie. Además, los mensajes del respaldo nativo no traen `x-original-*`: habría que sacar el
destino de `x-death`, que tras los escalones tiene varias entradas, o negarse a reprocesarlos.

#### B — La cola de trabajo, por `orderflow.retry-return`

La elegida. La DLQ ya nombra su cola (`q.<cola>.dlq` → `q.<cola>`), y el binding de vuelta existe
para cada cola de trabajo, porque es el camino por el que regresan los escalones. Funciona igual
con las tres clases de mensaje.

### Cómo leer sin consumir

#### A — API HTTP de management

La elegida, y la que fijaba el plan. El broker entrega el JSON hecho: headers como números y
cadenas, y el payload como texto o base64 según sea UTF-8 válido o no.

#### B — `basicGet` de N mensajes por AMQP y `basicNack(requeue=true)`

Tiene la misma semántica, porque es lo que hace el plugin por dentro, y no necesita un segundo
endpoint ni credenciales con el tag `management`. Se descarta porque los headers llegan como
`LongString`, `byte[]` y mapas anidados (`x-death`). Habría que convertirlos a JSON a mano, y no
compensa reabrir una decisión del plan. Es la salida si el tag `management` choca con RNF-12.

### Dónde vive el endpoint

#### A — `@RestController` autoconfigurado en `common-messaging`

Lo expondría cualquier servicio con web. Se descarta porque cuando `payment-service` tenga HTTP
(endpoint del simulador) habría dos puntos de entrada para lo mismo, y porque la librería tendría
que depender de `spring-web`, aunque sea de forma opcional.

#### B — Mecanismo en la librería, endpoint en `order-service`

La elegida. `DeadLetterBrowser` usa `java.net.http` y Jackson, que ya llega por `common-events`,
así que la librería no gana dependencias.

## Consecuencias

**Positivas**

- El replay solo lo procesa el consumidor que falló. Los demás no ven nada.
- Las tres clases de mensaje de la DLQ se reprocesan igual, traigan `x-original-*` o no.
- Nunca se pierde un mensaje: el ack de la DLQ llega después del confirm de la copia.
- Un peek dice qué falló sin abrir logs ni la UI de management, y no consume.

**Negativas**

- **El replay no es atómico.** Entre el confirm y el ack cabe una caída. El mensaje queda
  republicado y también en la DLQ. Si el primero se procesó bien, un segundo replay lo absorbe la
  idempotencia (ADR-003). Si volvió a fallar, la DLQ tendrá dos copias del mismo `message_id`.
- **El replay sigue el nombre de la cola, no los bindings.** La DLQ de una cola renombrada o
  borrada no se puede reprocesar: la copia vuelve por `mandatory`, el mensaje se queda en la DLQ y
  la respuesta es 503.
- **`x-original-*` puede acabar diciendo `orderflow.retry-return`.** El replay llega por ese
  exchange. Si un mensaje sin `x-original-*` (respaldo nativo) vuelve a fallar de forma transitoria,
  el escalón graba como origen la vuelta y no el exchange de negocio. Es la misma limitación que
  ADR-012 asume para lo que esperaba en un escalón al desplegar.
- **El peek no es gratis.** Cada mensaje leído se entrega y se devuelve: queda con
  `redelivered=true`. Mientras dura la llamada, los mensajes están sin ack, y un replay simultáneo
  puede encontrar la DLQ vacía y republicar menos de los pedidos.
- **Las credenciales del servicio necesitan el tag `management`.** Hoy todos usan el usuario por
  defecto del compose, que es administrador. Con un usuario por servicio (RNF-12), el de
  `order-service` necesitará además lectura sobre las cuatro DLQ y escritura sobre
  `orderflow.retry-return`.
- **`/api/v1/admin/**` no tiene autenticación.** order-service no está en el compose: se arranca
  en el host y escucha en todas las interfaces. En una red compartida, cualquiera en ella puede leer
  payloads y trazas de las cuatro DLQ y reprocesarlas. Es aceptable mientras solo corra en una
  máquina de desarrollo; antes de desplegarlo en cualquier otro sitio hace falta autenticar estos
  endpoints.
- **`count` vale 1 por defecto.** Vaciar una DLQ de 1 000 mensajes son 10 llamadas de 100. Es a
  propósito: reprocesar en bloque antes de corregir la causa solo devuelve los mensajes a la DLQ,
  12 min 35 s después si el fallo es transitorio.

## Cuándo revisitar esta decisión

- **Cuando se renombre o se parta una cola de trabajo.** Su DLQ necesitará un replay con destino
  explícito.
- **Cuando lleguen los usuarios por servicio (RNF-12)**, si el tag `management` resulta excesivo.
  Entonces el peek pasa a `basicGet` + requeue por AMQP.
- **Cuando la DLQ muestre mensajes con `x-replayed-at` que vuelven una y otra vez.** El replay se
  está usando en lugar de arreglar la causa.
- **Antes de desplegar fuera de local**, por la autenticación.

## Referencias

- `docs/PLAN.md` §2.5 (topología), §5.3 (administración de la DLQ)
- ADR-003 (idempotencia), que absorbe el replay duplicado
- ADR-011 (eventos adelantados), que cuenta con este replay
- ADR-012 (copia a la DLQ), que define los headers que el replay quita y conserva
