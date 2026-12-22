# ADR-001 — Usamos RabbitMQ como broker, no Kafka

- **Estado:** Aceptada
- **Fecha:** 2026-08-26
- **Contexto del sprint:** S1, tarea 1.10 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-07, RF-08 (retry y DLQ), RNF-04, RNF-05

## Contexto

OrderFlow existe para demostrar cuatro garantías de mensajería: outbox transaccional,
idempotencia, retry con DLQ y saga con compensación. El dominio es pobre a propósito. La elección
de broker debe optimizar **cuál hace más legibles esas cuatro garantías**, no cuál aguanta más
tráfico.

Los números que acotan la decisión:

- Volumen objetivo: **500 órdenes/min** (RNF-05), es decir ~8/s, con 4 eventos por saga → ~35 msg/s.
  Tres órdenes de magnitud por debajo de donde Kafka empieza a ser la respuesta obvia.
- Todo corre en **Docker Desktop sobre Windows**, junto a 4 servicios Spring Boot, Postgres,
  Jaeger, Prometheus y Grafana. La RAM es un límite real, no teórico.
- Presupuesto total: **67 h**. Lo que se gaste en operar el broker no se gasta en los mecanismos.
- La topología de §2.5 necesita **retry escalonado y dead-lettering**: eso en RabbitMQ son
  argumentos de cola (`x-message-ttl`, `x-dead-letter-exchange`) y en Kafka es código propio.

## Decisión

El broker es **RabbitMQ 4.3** con colas clásicas durables, exchange `topic` para el tráfico de
negocio y dead-lettering nativo.

## Alternativas consideradas

### A — Apache Kafka

Log particionado y persistente, orden por partición, replay del histórico y el throughput que
este proyecto no necesita. Se descarta por tres razones concretas:

1. **El retry escalonado y la DLQ no son nativos.** En Kafka hay que crear topics de reintento,
   un consumidor por topic y mover el mensaje a mano; en RabbitMQ es un argumento de cola. Como el
   mecanismo a *demostrar* es la política de fallos, conviene que el código muestre la política y
   no la fontanería que la emula.
2. **Coste conceptual desproporcionado.** Consumer groups, rebalanceos, gestión de offsets y
   compactación son temas que habría que aprender y depurar dentro de las 67 h, sin que ninguno
   aporte a la tesis del repo.
3. **Coste de RAM en local.** Un broker Kafka con KRaft junto a todo lo demás compite por memoria
   con los 4 servicios; el riesgo "4 servicios no arrancan por RAM" ya está en §12 y esto lo agrava.

### B — Redis Streams

Más ligero que ambos y con grupos de consumidores. Se descarta porque las garantías de durabilidad
dependen de la configuración de persistencia de Redis y el dead-lettering se construye a mano: dos
puntos débiles justo en lo que el repo quiere demostrar como sólido.

### C — Postgres como cola (`LISTEN/NOTIFY` + `SKIP LOCKED`)

Tentador porque la infraestructura ya está y el outbox ya usa `SKIP LOCKED`. Se descarta porque
sin broker no hay nada que demostrar: el problema del proyecto es precisamente **la frontera entre
la base de datos y el sistema de mensajes**, y con una cola en la misma base esa frontera —y con
ella el outbox— desaparece.

## Consecuencias

**Positivas**

- Retry escalonado y DLQ se expresan como topología declarada (`Declarables`, tarea 1.7) y se
  verifican con un test que publica con cada routing key real.
- La UI de management hace visible dónde se atasca un mensaje: es la herramienta de diagnóstico
  del subagente `messaging-debugger` y material directo para las capturas del README.
- El enrutado por `topic` permite el fan-out de §2.2 (añadir `notification-service` no toca a
  ningún productor) con un binding, sin código.

**Negativas**

- **No hay replay del histórico.** Un consumidor nuevo solo recibe lo que se publique a partir de
  su suscripción: si `notification-service` arranca tarde, esos eventos se perdieron para él. Con
  Kafka bastaría con leer desde el offset 0. Mitigación parcial: la topología se declara al
  arrancar cualquier servicio, así que las colas existen aunque su consumidor aún no.
- **No hay orden garantizado por agregado.** RabbitMQ ordena dentro de una cola con un consumidor,
  pero con `prefetch: 10` y `concurrency: 2` dos eventos de la misma orden pueden procesarse a la
  vez. Por eso la máquina de estados de §4.4 tolera desorden explícitamente y registra
  `IGNORED_OUT_OF_ORDER` en vez de fallar. Eso es trabajo extra que Kafka con clave de partición
  daría gratis.
- **Techo de throughput mucho más bajo.** No es un problema a 35 msg/s, pero cierra la puerta a
  reutilizar este diseño tal cual en un sistema de alto volumen.
- **Las quorum queues quedan fuera.** Son la opción moderna y más segura ante fallos de nodo, pero
  no soportan TTL por mensaje; el diseño de un escalón = una cola (ADR-005) sí encajaría con ellas,
  así que queda como evolución posible y no como algo cerrado. *(Corregido en ADR-005: las quorum
  queues soportan TTL por mensaje desde RabbitMQ 3.10. La evolución sigue abierta.)*

## Cuándo revisitar esta decisión

- Cuando aparezca un consumidor que necesite **releer el histórico** (analítica, reconstrucción de
  estado): eso es el argumento de Kafka y no se emula bien con un broker de colas.
- Cuando un consumidor exija **orden estricto por agregado** y tolerar desorden deje de ser viable.
- Cuando el volumen sostenido supere el orden de **10k msg/s**.

## Referencias

- `docs/PLAN.md` §2.5 (topología), §4.4 (tolerancia a desorden), §12 (riesgo de RAM)
- ADR-005 (topología de retry) y ADR-006 (semántica de entrega), que dependen de esta elección
