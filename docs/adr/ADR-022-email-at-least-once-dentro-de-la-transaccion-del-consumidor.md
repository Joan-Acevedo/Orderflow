# ADR-022 — notification-service envía el email dentro de la transacción del consumidor (at-least-once), a un destinatario fijo y probado contra Mailpit

- **Estado:** Aceptada
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S4, tarea 4.4 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-13 (notificaciones de la orden)

## Contexto

§2.2 define `notification-service` como el consumidor de `order.*` por `q.notification.order`, con
`sent_notification` y `processed_message` como único estado. Existe para demostrar el fan-out: añadir
un consumidor no obliga a tocar a ningún productor. §5.2 deja escrito su límite: el efecto es externo
(un email), así que la marca de `processed_message` y el envío no pueden ser atómicos. Lo que ya
existe y condiciona la decisión:

- **La cola ya está.** `OrderflowTopology` declara `q.notification.order` (`order.#`), sus cuatro
  escalones y su DLQ desde la 1.7. El servicio es un esqueleto con trazado y sin base ni broker.
- **Ningún evento trae a quién escribir.** `order.created.v1` trae `customerId`, un UUID sin datos
  de contacto. `order.confirmed.v1` y `order.cancelled.v1` solo traen `orderId`. No hay servicio de
  clientes: el dominio es pobre a propósito.
- **`order.timed_out.v1` siempre acaba en un `order.cancelled.v1`.** Desde `PENDING` salen los dos
  a la vez. Desde `INVENTORY_RESERVED`, el `cancelled` sale cuando inventario devuelve el stock
  (ADR-016).
- **El `ErrorClassifier` solo enumera lo permanente** (ADR-010). Spring envuelve los fallos de
  JavaMail en `MailSendException`, y el rechazo SMTP no viaja en la cadena de causas sino en
  `getMessageExceptions()`: sin hacer nada, todo fallo de envío sería transitorio.
- **MailHog, el que nombra el plan, no se mantiene.** Su última versión es la v1.0.1, de 2020.
  Mailpit es su sucesor directo, con los mismos puertos (SMTP 1025, UI 8025) y una API HTTP de
  búsqueda. Además, su modo *chaos* hace que el SMTP rechace con el código que se le pida.
  Comprobado contra la v1.35.1: con `PUT /api/v1/chaos` y `Recipient` a 451 con probabilidad 100,
  el `RCPT TO` se rechaza, y con probabilidad 0 se acepta.
- **Presupuesto de la tarea: 1,5 h**, y es el primer candidato al recorte (§12).

## Decisión

**El email se envía dentro de la transacción del `IdempotentHandler`, y la entrega es
*at-least-once*.** El orden dentro de esa transacción es:

1. Se marca el mensaje en `processed_message`.
2. Se ejecuta `INSERT … ON CONFLICT (order_id, notification_type) DO NOTHING` en `sent_notification`.
3. Si la fila es nueva, se envía por SMTP.
4. Se hace commit.

Si el envío falla, se revierten la marca y la fila, y el mensaje sigue la política de fallos de
siempre.

El resto:

- **Un email por hito.** `order.created.v1` envía `ORDER_RECEIVED` con las líneas y el total,
  `order.confirmed.v1` envía `ORDER_CONFIRMED`, y `order.cancelled.v1` envía `ORDER_CANCELLED` con
  el motivo. `order.timed_out.v1` y cualquier otro `order.*` se confirman sin email ni marca, igual
  que hace la saga con lo que no le afecta. El vencimiento no avisa porque ya avisará su `cancelled`.
  Un mensaje sin tipo va a la DLQ.
- **El rechazo SMTP se clasifica por su código.** Un 5xx es permanente y va a la DLQ al primer
  intento. Un 4xx, un fallo de conexión o un timeout es transitorio y va al escalón siguiente. El
  adaptador de correo lee el código de `getMessageExceptions()` y lanza
  `PermanentProcessingException` para los 5xx. Si el servidor ya respondió 250 al DATA y lo único
  que falla es el cierre (el QUIT), el email cuenta como enviado: reintentarlo lo duplicaría.
- **El destinatario es fijo y configurable** (`ORDERFLOW_NOTIFICATION_TO`, por defecto
  `customers@orderflow.test`). El `orderId` va en el asunto y en el header `X-Orderflow-Order-Id`.
  El texto está en inglés, como el README: es lo que se ve en la demo.
- **Mailpit v1.35.1 sustituye a MailHog** en el compose y en los tests, como contenedor de
  Testcontainers.
- **Ni outbox ni JPA.** El servicio no publica eventos: excluye las autoconfiguraciones del outbox de
  `common-messaging`, que si no muestrearían una tabla `outbox_event` que no existe. Su única tabla
  propia es de una sola fila por notificación y se escribe con `JdbcTemplate`.
- **Timeouts SMTP de 5 s** (conexión, lectura y escritura), porque el envío ocurre con la
  transacción abierta.

## Alternativas consideradas

### A — Enviar después del commit (*at-most-once*)

La marca y la fila comitean primero y el email sale después. Saca el SMTP de la transacción, pero un
fallo de envío deja el mensaje confirmado y la fila escrita: el email se pierde y ningún reintento lo
recupera. Se descarta porque perder un aviso en silencio es peor que repetirlo, y el plan declara
*at-least-once* (§5.2).

### B — Un outbox de emails

La transacción del consumidor escribe la notificación como `PENDING`, y un job la envía y la marca
`SENT`. Saca el SMTP de la transacción del consumidor y no ocupa una conexión mientras espera. Se
descarta porque:

- **Duplica el reintento.** Los escalones del broker ya existen y tienen métricas y DLQ. Un job
  necesitaría su propio backoff, su límite y su sitio para lo que no sale.
- **No cierra la ventana.** Si el job muere entre el `250 OK` y el `UPDATE … SENT`, el email se
  repite igual.
- **No cabe en 1,5 h**, con un job, sus estados y su prueba.

Es la opción a la que migrar si el envío fuera lento o el volumen alto (ver abajo).

### C — Una dirección por cliente, con proyección local

El servicio guarda el `customerId` de `order.created.v1` y escribe a una dirección sintética por
cliente. Un `confirmed` o un `cancelled` que llegue antes que su `created` se reintenta como
adelantado (ADR-011). Se descarta porque añade una tabla y lógica de orden al servicio que primero
se recorta, y el dato de contacto seguiría siendo inventado: una dirección por cliente en vez de una
fija.

### D — Añadir `customerId` (o un email) a `order.confirmed.v1` y `order.cancelled.v1`

Es un cambio compatible (campo opcional, sin `.v2`, §3.3). Se descarta porque obliga a tocar
`order-service` y los contratos, y el servicio existe precisamente para demostrar que un consumidor
nuevo no toca a nadie.

### E — MailHog, como decía el plan

Se descarta porque lleva sin mantenimiento ni parches de seguridad desde 2020. Mailpit ocupa su
lugar sin cambiar puertos, y su modo *chaos* prueba el SMTP que rechaza sin parar ni reiniciar
contenedores. Con MailHog habría que parar el contenedor, y eso solo prueba "conexión rechazada",
no un 4xx frente a un 5xx.

## Consecuencias

**Positivas**

- **Ningún productor cambia:** ni código, ni contratos, ni topología.
- **Hay dos capas de deduplicación.** `processed_message` para la misma entrega, y
  `UNIQUE (order_id, notification_type)` para el mismo hecho con otro `message_id`. La segunda
  también cubre un replay posterior a la limpieza de `processed_message` (30 días, §4.2). Es la
  misma idea que el `UNIQUE (order_id)` de las reservas (§4.5).
- **Un SMTP caído no pierde avisos.** El mensaje recorre los escalones y el email sale cuando el
  servidor vuelve.
- **El 4xx frente al 5xx se prueba de verdad**, contra un servidor SMTP real que rechaza.

**Negativas**

- **Puede salir un email repetido.** Si el proceso muere, o el commit falla, después del
  `250 OK` del SMTP, la reentrega lo envía otra vez. Es la ventana que documenta §5.2 y no se cierra.
- **El envío ocupa una conexión del pool.** Con la transacción abierta, cada consumo retiene una
  conexión de Hikari mientras habla con el SMTP: hasta 15 s si el servidor se cuelga (tres
  timeouts de 5 s). Con 8 consumidores y 10 conexiones, un SMTP lento casi agota el pool del
  servicio.
- **Un error de configuración manda todos los avisos a la DLQ.** Un destinatario mal escrito
  produce un 5xx en cada envío. Los avisos se recuperan con el replay (ADR-013) una vez corregido.
- **Un 4xx sostenido acaba en la DLQ.** Si un servidor que rechaza temporalmente lo hace más de lo
  que dura la escalera de retry (12 min 35 s), el aviso sale como `retries-exhausted`.
- **Todos los avisos van al mismo buzón.** No se demuestra el manejo de datos de contacto.
- **Un hecho repetido se avisa una sola vez.** La clave única es por tipo, así que una orden no
  podría notificarse dos veces como cancelada. Hoy no puede pasar: `CANCELLED` es terminal.

## Cuándo revisitar esta decisión

- Cuando exista un dato de contacto real: un servicio de clientes, o el email en el evento.
- Cuando `hikaricp.connections.pending` de notification-service pase de cero de forma sostenida.
  Eso indica que el SMTP retiene conexiones y toca el outbox de emails (alternativa B).
- Cuando un email repetido deje de ser aceptable. Habría que pasar a un proveedor que acepte clave
  de idempotencia en el envío.

## Referencias

- `docs/PLAN.md` §2.2, §5.2 y §12; ADR-003 (idempotencia), ADR-010 (clasificación de errores),
  ADR-011 (eventos adelantados y tardíos), ADR-013 (replay de la DLQ), ADR-016 (timeout de saga).
- Mailpit: <https://github.com/axllent/mailpit> · modo chaos:
  <https://mailpit.axllent.org/docs/integration/chaos/>
