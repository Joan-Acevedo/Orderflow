# ADR-021 — Prometheus raspa el actuator de cada servicio y la alerta de DLQ es una regla de Prometheus probada con promtool

- **Estado:** Aceptada
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S4, tarea 4.3 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-08 (métricas de negocio, dashboard y alerta de DLQ)

## Contexto

§8.2 pide métricas de negocio, un dashboard de Grafana versionado con 6 paneles y una alerta
cuando una DLQ pase de 10 mensajes durante 1 minuto. §5.3 deja para esta tarea un séptimo: el
estado del circuit breaker del gateway de pago. Lo que ya existe y condiciona la decisión:

- **Los contadores de mensajería ya están** (`orderflow.messages.processed`, `.failures`, `.retry`),
  registrados en el `MeterRegistry` de cada servicio. Ninguno sale del proceso: no hay registro de
  exportación ni endpoint expuesto.
- **inventory-service y payment-service no tienen servidor HTTP.** Son consumidores puros con
  `spring-boot-starter`. Solo order-service sirve HTTP (8181).
- **Los servicios aún no corren en el compose.** Se arrancan en el host; sus imágenes llegan con la
  4.6. El compose tiene Postgres, RabbitMQ (con `rabbitmq_prometheus`) y Jaeger.
- **El plugin de RabbitMQ da la profundidad por cola solo en `/metrics/per-object`.** En `/metrics`
  la suma de todas, sin la etiqueta `queue`. Comprobado contra RabbitMQ 4.3: `per-object` da
  `rabbitmq_queue_messages_ready` y `_unacked`, pero no un total `rabbitmq_queue_messages`.
- **La traza ya sale por OTLP** a Jaeger (ADR-019), con el cliente HTTP del JDK.
- **Presupuesto de la tarea: 2,5 h.**

## Decisión

**Prometheus raspa `/actuator/prometheus` de cada servicio** y `/metrics/per-object` de RabbitMQ.
inventory-service y payment-service añaden `spring-boot-starter-web` para servir solo actuator (8182
y 8183). Todas las métricas llevan la etiqueta `service` como etiqueta común de Micrometer.

**La alerta de DLQ es una regla de Prometheus** (`infra/prometheus/rules/`), por cola, sobre
`ready + unacked`, y tiene tests de `promtool test rules` que corren en `./gradlew build`.

El resto:

- **Las métricas de negocio cuentan lo que comitea.** `orderflow.orders`, `orders.terminal` y
  `saga.duration` se registran en el `afterCommit` de la transacción que creó o cerró la orden, como
  ya hace `IdempotentHandler`: un contador no se deshace si la transacción se revierte.
- **Los gauges del outbox se muestrean, no se consultan en el scrape.** Un hilo propio consulta
  `outbox_event` cada 5 s; el gauge lee el último valor. Si la consulta falla, o la última muestra
  tiene más de tres intervalos porque la consulta sigue colgada, el gauge vale `NaN`.
- **`messages.processed` gana `result=retry` y `result=dlq`**, que §8.2 pedía y no se emitían. Toda
  entrega que llega al dispatcher acaba contada en uno de los cuatro desenlaces, salvo los tipos que
  un consumidor descarta sin efecto antes del `IdempotentHandler` (la saga recibe `payment.refunded.v1`
  por `payment.#` y no le cambia nada): esos se confirman sin contarse.
- **Grafana y Prometheus van en el compose** con el datasource, el dashboard y las reglas montados
  desde el repo. Grafana abre el dashboard como página de inicio, con acceso anónimo de lectura.
- **notification-service se queda fuera** hasta la 4.4: hoy no tiene nada que medir.

## Alternativas consideradas

### A — Empujar las métricas por OTLP al receptor OTLP de Prometheus

Los servicios ya exportan trazas por OTLP; con `micrometer-registry-otlp` empujarían también las
métricas, y los consumidores no necesitarían servidor HTTP. Se descarta porque:

- **Cambia los nombres por el camino.** Prometheus traduce los nombres OTLP con sus propias reglas
  de sufijos y unidades; los del dashboard ya no serían los que Micrometer documenta.
- **Pierde la señal `up`.** Con scrape, un servicio caído sale como target `DOWN`. Con push,
  simplemente deja de llegar.
- **Es otro camino que depurar** en una tarea de 2,5 h: delta frente a acumulativo, intervalo de
  envío y el flag `--web.enable-otlp-receiver`.

### B — Un servidor HTTP mínimo hecho a mano en los consumidores

Con el `HttpServer` del JDK y `PrometheusMeterRegistry.scrape()`. Evita Tomcat, pero reimplementa
mal lo que actuator ya da (salud, negociación de formato) y sería el único servicio sin el
endpoint estándar. Se descarta.

### C — La alerta como regla gestionada por Grafana

Se aprovisiona en YAML y se ve en la misma herramienta que el dashboard. Se descarta porque no hay
forma razonable de probarla: habría que levantar Grafana, inyectar series y esperar a su evaluador.
La regla de Prometheus se prueba con `promtool test rules` en segundos y con series sintéticas.

### D — Gauges del outbox que consultan la base en cada scrape

Es menos código: sin hilo y sin estado. Se descarta porque ata el scrape a la base: si Postgres no
responde, el gauge espera al pool (30 s), el scrape agota su timeout y se pierden **todas** las
métricas del servicio, justo en el incidente en el que más se miran.

## Consecuencias

**Positivas**

- **Una métrica renombrada rompe un test, no un panel.** `MetricsContractIT` cruza cada métrica
  del dashboard y de la alerta con el scrape real de los tres servicios y del broker.
- **La alerta está probada:** dispara a 11 mensajes durante 1 minuto, no dispara a 10, no dispara
  si baja antes del minuto y cuenta los `unacked` que deja un peek de la DLQ.
- **Un servicio caído se ve** como target `DOWN` en Prometheus y como hueco en los paneles.
- **El dashboard y la alerta son código**: se revisan en el PR y no se pierden al recrear un
  contenedor.

**Negativas**

- **Los consumidores arrancan Tomcat** solo para actuator: más memoria y un puerto abierto por
  servicio, y el `build.gradle.kts` ya no dice "consumidor puro".
- **Prometheus raspa el host** (`host.docker.internal`) mientras los servicios no estén en el
  compose. En Linux funciona por el `host-gateway` del compose; un cortafuegos del host puede
  bloquearlo y los targets salen `DOWN` sin que los servicios tengan nada mal.
- **El lag del outbox llega con hasta 5 s de retraso**, más el intervalo de scrape. Sirve para ver
  un outbox atascado, no para medir latencias de publicación por debajo de 10 s.
- **`NaN` no es cero.** Con la base caída, el panel del outbox se queda en blanco en vez de mostrar
  la cola que crece. Es lo honesto, pero el que mire el panel tiene que saberlo.
- **Las series conocidas se registran a cero, y eso hay que mantenerlo.** Un contador con etiquetas
  que nace con su primer suceso no tiene un 0 anterior, y `rate()`/`increase()` no lo ven: en la
  verificación manual, los paneles de cierres, duración y reintentos salían vacíos con las series
  ya en el scrape. `MicrometerSagaMetrics` registra al arrancar `CONFIRMED/none`, `CANCELLED` con
  cada motivo de los contratos de evento y los dos timers; el `ManualAckDispatcher`, con el primer
  mensaje de cada consumidor, sus cuatro desenlaces, sus dos tipos de fallo y un reintento por
  escalón. Un motivo nuevo que no se añada a esa lista se sigue contando, pero su primer suceso no
  sale en las tasas. `MicrometerSagaMetricsTest` escribe la lista a mano para que un motivo nuevo
  obligue a pasar por ahí.
- **Sin Alertmanager nadie recibe la alerta.** Se ve en Prometheus (`/alerts`) y en la serie
  `ALERTS`. Mandarla a un canal es trabajo de despliegue, fuera del alcance de la demo.
- **El contador de órdenes creadas no se llama `orderflow.orders.created`**, como decía §8.2.
  `_created` es un sufijo reservado de OpenMetrics y el cliente de Prometheus lo quita: saldría como
  `orderflow_orders_total` y el nombre del código no sería el del dashboard. Se llama
  `orderflow.orders`. Lo encontró `MetricsContractIT` en su primera ejecución.
- **El `reason` de `orders.terminal` es un texto que viene en los eventos.** Lo escriben servicios
  propios con valores cerrados (`CARD_DECLINED`, `SAGA_TIMEOUT`…), pero no hay lista blanca: un
  productor con un motivo libre dispararía la cardinalidad.

## Cuándo revisitar esta decisión

- **Cuando los servicios corran en el compose (4.6):** los targets pasan a nombres de servicio y
  desaparece `host.docker.internal`.
- **Si hay despliegue real:** Alertmanager con un receptor, o pasar la regla a Grafana si es ahí
  donde se gestionan las alertas del equipo.
- **Si un servicio escala a varias réplicas detrás de un balanceador:** el scrape estático deja de
  servir y hace falta descubrimiento de servicios, o volver a evaluar el push por OTLP.
- **Si `reason` deja de ser un valor cerrado:** lista blanca con un `OTHER` para lo desconocido.

## Referencias

- `docs/PLAN.md` §8.2 (métricas), §10 tarea 4.3
- ADR-012 (DLQ con diagnóstico), ADR-013 (peek y replay de la DLQ), ADR-019 (traza por OTLP)
- <https://docs.spring.io/spring-boot/3.5/reference/actuator/metrics.html>
- <https://www.rabbitmq.com/docs/prometheus>
- <https://prometheus.io/docs/prometheus/latest/configuration/unit_testing_rules/>
