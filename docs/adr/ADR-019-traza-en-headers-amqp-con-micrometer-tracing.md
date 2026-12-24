# ADR-019 — La traza cruza el broker en el header `traceparent` de AMQP, con Micrometer Tracing sobre OpenTelemetry y la instrumentación de Spring AMQP

- **Estado:** Aceptada. La completa ADR-020 (tarea 4.2): el outbox ya no parte la traza, el
  `traceparent` guardado deja de pisarse y el campo del sobre se queda como está.
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S4, tarea 4.1 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-07 (una traza que atraviesa HTTP → outbox → RabbitMQ → servicios)

## Contexto

El plan (§8.1) pide un solo `traceId` desde el POST hasta el último consumidor, visible en Jaeger.
La 4.1 cubre el tramo del broker: que el contexto de traza viaje del productor al consumidor. Unir
los tramos a través del outbox es la 4.2.

Lo que ya existe y condiciona la decisión:

- **Jaeger 2.20.0 en el compose**, con OTLP en 4317 (gRPC) y 4318 (HTTP). Guarda en memoria.
- **El sobre CloudEvents tiene un campo `traceparent`** (extensión de trazado distribuido). Hoy
  siempre es `null`: `CreateOrderService` lo crea vacío y cada consumidor copia el del evento que
  recibe. `OutboxAppender` lo guarda en `outbox_event.headers` y `OutboxPublisher` lo pone como
  header del mensaje.
- **Se publica por dos caminos.** El outbox publica con `RabbitTemplate.send`. Las copias de retry,
  de la DLQ y del replay salen por `ConfirmedPublisher`, con `basicPublish` sobre el canal real
  (ADR-012), y llevan los headers del original tal cual.
- **Se consume con `@RabbitListener`** sobre el contenedor simple, con ack manual (invariante 3).
- **Versiones del BOM de Boot 3.5.16:** Micrometer Tracing 1.5.12 y OpenTelemetry 1.49.0. Boot
  muestrea el 10 % por defecto, y en un `@SpringBootTest` pone `management.tracing.enabled=false`
  salvo que el test pida `@AutoConfigureObservability`.
- **`opentelemetry-exporter-otlp` manda por OkHttp**, que está escrito en Kotlin y trae
  `kotlin-stdlib`. `payment-service` lo excluye a propósito (ADR-014), porque con Kotlin en el
  classpath Spring activa sus rutas de Kotlin.

## Decisión

Micrometer Tracing con el puente de OpenTelemetry, y la instrumentación propia de Spring AMQP
activada por YAML en cada servicio (`spring.rabbitmq.template.observation-enabled` y
`spring.rabbitmq.listener.simple.observation-enabled`). Al publicar, Spring AMQP abre un span
PRODUCER y escribe su contexto W3C en el header `traceparent`. Al consumir, lo lee y abre el span
CONSUMER como hijo. **El portador entre servicios es ese header, no el campo del sobre.**

El resto:

- **Retry, DLQ y replay no se instrumentan.** Copian los headers, así que cada reintento sale como
  otro span CONSUMER colgado del mismo PRODUCER.
- **Etiqueta `orderflow.correlation_id`** en los spans de envío y de consumo, leída del header
  `correlationid` por un `ObservationFilter` de `common-messaging` (§8.1, punto 4).
- **Exportación OTLP/HTTP** a `http://localhost:4318/v1/traces` con el cliente HTTP del JDK
  (`opentelemetry-exporter-sender-jdk`) en lugar de OkHttp. El destino y la probabilidad de muestreo
  (1.0 por defecto) se cambian por variable de entorno.
- **En los tests**, los de un servicio siguen con el trazado apagado, que es lo que hace Boot. El
  e2e lo enciende: cada contexto guarda sus spans en memoria, no exporta a ningún sitio y muestrea
  el 100 %, sin depender de la variable de entorno.

## Alternativas consideradas

### A — El agente Java de OpenTelemetry

Instrumenta sin código el cliente de RabbitMQ, JDBC y HTTP con un `-javaagent`. Se descarta porque
la 4.2 necesita código que hable con el tracer de todas formas: el agente no sabe que una fila de
`outbox_event` se escribió dentro de un span. Además, mete un segundo modelo de instrumentación
junto a las métricas de Micrometer (§8.2), y el e2e no podría usarlo: corre los tres servicios en una
sola JVM y el agente es de la JVM, no de cada contexto. Por último, esconde justo el mecanismo que
este repo quiere enseñar.

### B — Propagar a mano con el campo `traceparent` del sobre

Cada consumidor leería el campo y abriría su span con ese padre. Se descarta porque es reescribir lo
que Spring AMQP ya hace (abrir y cerrar spans, marcar el tipo, registrar el error), y porque el campo
solo se puede leer después de parsear el cuerpo: un mensaje envenenado no tendría span, y es el que
más interesa ver. El campo se queda como está. La 4.2, que es la que escribe el contexto en el
outbox, decide qué hacer con él.

### C — Brave como puente y Zipkin como formato

Lo soporta Boot igual de bien. Se descarta porque Jaeger v2 habla OTLP de forma nativa y el plan ya
eligió OpenTelemetry (§1). Con Brave haría falta el receptor de Zipkin en Jaeger.

### D — El exportador con OkHttp, que es el que trae por defecto

Es una línea menos en cada `build.gradle.kts`. Se descarta porque devolvería `kotlin-stdlib` a los
cuatro servicios, incluido `payment-service`, que lo excluye a propósito (ADR-014).

## Consecuencias

**Positivas**

- Cada salto del broker se ve en Jaeger como un span del emisor y otro del receptor, en la misma
  traza. Los reintentos salen como varios CONSUMER bajo un mismo PRODUCER, separados por el TTL de
  su escalón: la escalera de retry se ve en la línea de tiempo.
- Los servicios no tienen código de trazado, solo configuración. Lo único propio es el filtro de
  la correlación.
- Boot añade `traceId` y `spanId` a cada línea de log mientras hay un span abierto. Un
  `consumer=… va a la DLQ` del `ManualAckDispatcher` lleva el id de la traza que lo explica.
- Buscar `orderflow.correlation_id=<id>` en Jaeger devuelve todas las trazas de una saga.

**Negativas**

- **Hasta la 4.2, el outbox parte la traza en una por salto.** El publicador corre en su propio
  hilo, sin span abierto, así que cada publicación empieza una traza nueva. Una orden confirmada
  son una traza del POST y una por cada evento publicado. Lo único que las une es la etiqueta de
  correlación.
- **El `traceparent` guardado en `outbox_event.headers` se pisa al publicar.** `OutboxPublisher`
  copia esos headers al mensaje y Spring AMQP escribe encima el contexto del span de envío. Hoy no
  se pierde nada, porque el valor siempre es `null`. La 4.2 tiene que restaurar ese contexto como
  padre del span de envío, no copiarlo como header.
- **Dos portadores que pueden discrepar**: el header y el campo del sobre. Para los spans manda el
  header.
- **El span de envío se cierra antes del publisher confirm.** Cubre el `basicPublish`, y
  `OutboxPublisher` espera el confirm después. Un envío que el broker nunca confirma se ve en Jaeger
  como un span correcto, y su reenvío como otra traza.
- **Cambia el timer del listener.** Con la observación activa, Spring AMQP deja de crear el timer
  `spring.rabbitmq.listener`, y en su lugar sale `spring.rabbit.listener`, con otras etiquetas. Hoy
  no lo lee nada. El panel de la 4.3 tiene que usar el nombre nuevo.
- **Las copias de retry y de la DLQ no tienen span propio.** La espera en un escalón es un hueco
  entre dos spans de consumo, sin nada que diga "esperó 30 s en `retry.30s`". Lo que se decidió está
  en el log, con el `traceId`, y en `orderflow.messages.retry`.
- **Muestreo al 100 %.** Una orden confirmada deja 9 spans: el POST, cuatro envíos y cuatro
  consumos. Con la carga de la 4.5 (500 órdenes/min) son unos 4.500 spans por minuto en un Jaeger que
  guarda en memoria y lo pierde al reiniciarse. Fuera de la demo, `ORDERFLOW_TRACING_SAMPLING` tiene
  que bajar.
- **El job del timeout de saga deja una traza cada 30 s** (`task saga-timeout-job.sweep`), haya
  órdenes que vencer o no: Boot instrumenta los `@Scheduled`. Son 2.880 trazas al día en Jaeger.
  Se deja así porque es la raíz natural del vencimiento de una orden. Cuando la 4.3 exponga
  `/actuator/prometheus`, cada scrape será otra traza. Si estorban, un `ObservationPredicate` las
  filtra.
- **JDBC no se instrumenta.** El tiempo de Postgres queda dentro del span de consumo, sin desglose.
- **Con el cliente del JDK solo hay transporte HTTP.** Poner `management.otlp.tracing.transport:
  grpc` falla al arrancar, porque no hay ningún emisor de gRPC en el classpath.
- **El e2e tiene una diferencia más con producción.** Además de las dos de `OrderflowStack`
  (configuración y migraciones), no exporta a Jaeger, guarda los spans en memoria y fija el
  muestreo al 100 %. Por eso el e2e no detecta un muestreo mal puesto en el YAML.

## Cuándo revisitar esta decisión

- **Al cerrar la 4.2.** Hay que decidir si el campo `traceparent` del sobre sigue teniendo sentido
  cuando el outbox guarde y restaure el contexto, o si se quita del contrato con una `.v2` (ADR-008).
  *(Resuelto en la 4.9: se quitó sin `.v2`, porque nunca viajó con valor. ADR-008.)*
- **Si la 4.5 mide que el trazado pesa en el p95 del POST.** Entonces toca bajar el muestreo. El
  flag de muestreado viaja en el `traceparent`, así que los consumidores respetan la decisión del
  productor. *(La 4.5 lo midió a 500 órdenes/min: 12,7 ms con el muestreo al 100 % y 12,6 ms al 0 %.
  En el POST no pesa, y la demo sigue al 100 %. En la saga confirmada sí: media de 0,465 s frente a
  0,400 s y p95 de 0,63 s frente a 0,55 s, unos 65 ms más. Fuera de la demo, es otro motivo para
  bajar el muestreo: `docs/carga-k6.md`, ADR-023.)*
- **Cuando haga falta ver Postgres dentro de la traza**: `datasource-micrometer` añade los spans de
  JDBC sin tocar este diseño.
- **Si el sistema se despliega con un colector OTLP por gRPC**: hay que añadir un emisor de gRPC, o
  volver a OkHttp y aceptar `kotlin-stdlib`.

## Referencias

- `docs/PLAN.md` §8.1 (traza distribuida), §7.1 (e2e en una sola JVM)
- ADR-012 (copias con `ConfirmedPublisher`), ADR-014 (exclusión de `kotlin-stdlib`)
- <https://docs.spring.io/spring-amqp/reference/amqp/receiving-messages/micrometer-observation.html>
- <https://docs.spring.io/spring-boot/3.5/reference/actuator/tracing.html>
- <https://www.w3.org/TR/trace-context/>
- <https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/distributed-tracing.md>
