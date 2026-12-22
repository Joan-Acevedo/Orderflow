# ADR-018 — La suite de caos rompe la pila e2e con la configuración de producción: contenedores parados de verdad, servicios cerrados y un ack interceptado

- **Estado:** Aceptada
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S3, tarea 3.8 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-01 (ningún evento se pierde), RNF-04 (el sistema sobrevive a un
  reinicio del broker)

## Contexto

La tabla de §7.3 pide seis escenarios: broker caído, consumidor que muere entre el efecto y el ack,
Postgres caído durante la publicación, mensaje duplicado, mensaje envenenado y saga estancada. Cada
mecanismo ya tiene su test por servicio. Lo que falta es demostrar que el **sistema** se recupera
solo cuando el fallo cae en mitad del flujo.

Lo que ya existe y condiciona la decisión:

- `e2e-tests` levanta los tres servicios de la saga en la misma JVM (`OrderflowStack`), cada uno con
  su base y su usuario, contra el Postgres y el RabbitMQ compartidos de `SharedContainers`.
- `ContainerLifecycle` ya para y arranca el **mismo** contenedor con los puertos del host fijados.
  `OutboxAtomicityIT` lo usa con el broker. Con Postgres no sabía esperar a que volviera.
- Las imágenes Docker de los servicios llegan en la tarea 4.6. Hoy no hay procesos separados que
  matar.
- La ventana entre el commit del efecto y el `basicAck` dura microsegundos. Desde fuera del
  proceso no se puede acertar.
- El umbral del timeout de saga es de 2 min y el job barre cada 30 s (ADR-016). La escalera de
  retry suma 12 min 35 s y el backoff del outbox llega hasta 5 min.
- El repo es privado y el plan Free da 2.000 min/mes de Actions (§9.1).

Hay que decidir contra qué sistema corre la suite, con qué configuración, cómo se mata cada pieza y
cómo se llega a la ventana entre commit y ack.

## Decisión

**Dónde.** La suite vive en `e2e-tests`. Son clases `*ChaosIT` con `@Tag("chaos")` y corren sobre
la misma `OrderflowStack` que el flujo feliz, **con la configuración de producción**: escalones de
5 s, 30 s, 2 min y 10 min, backoff del outbox hasta 5 min, timeout de 2 min y barrido cada 30 s.
Las esperas se dimensionan con esos valores. No se recortan los valores para que la suite vaya más
rápido.

**Cómo se rompe cada pieza.**

| Pieza | Cómo se provoca el fallo |
|---|---|
| RabbitMQ y Postgres | `docker stop` y `docker start` del contenedor real, con `ContainerLifecycle`. `start()` no vuelve hasta que un cliente real conecta: AMQP para el broker y `SELECT 1` para Postgres |
| `payment-service` caído | Se cierra su contexto de Spring. Después se levanta otro contra la misma base |
| `payment-service` sin consumir | Se paran sus contenedores de listeners (`RabbitListenerEndpointRegistry`). El servicio sigue vivo y los mensajes se acumulan en su cola |
| Muerte entre commit y ack | `CaidaAntesDelAck`, un `BeanPostProcessor` que la pila instala en los tres contextos y que envuelve el `ManualAckDispatcher` en un proxy |

**El interceptor del ack.** Está inerte hasta que un test lo arma para un consumidor y un mensaje.
Cuando está armado, le pasa al dispatcher un canal cuyo `basicAck` para ese mensaje **aborta el
canal físico** en vez de confirmar. El código de producción corre entero: el listener, el
`IdempotentHandler`, el commit y el dispatcher. Solo cambia el ack. El broker devuelve el mensaje a
la cola marcado `redelivered`, igual que si el proceso hubiera muerto en ese punto.

**La saga estancada.** No se esperan los 2 min: se retrasa `status_changed_at` con SQL, como en
`SagaTimeoutIT`. El job barre con su periodo de producción.

**CI.** Un job `chaos` corre `./gradlew chaosTest` después de `build-test` y bloquea el merge.

## Alternativas consideradas

### A — Lanzar una excepción justo después del commit

Es lo que decía §7.3 al principio. La excepción pasa por el `ManualAckDispatcher`, que la clasifica
como transitoria, deja una copia en el escalón de retry y **confirma** el original. La copia vuelve
5 s después y la idempotencia la descarta. Así se probaría el retry, que ya cubre `RetryTierIT`. No
se probaría que el broker reentrega un mensaje sin ack, que es lo que dice el escenario. Descartada.

### B — Procesos separados con `docker compose` y `docker kill`

Es lo más fiel: un `kill -9` de verdad y la conexión TCP cortada en seco. Se descarta por ahora por
tres motivos. Las imágenes no existen hasta la 4.6. La ventana entre commit y ack sigue sin poder
acertarse desde fuera. Y cada run de CI tendría que construir tres imágenes con minutos limitados.

### C — Toxiproxy entre los servicios y sus dependencias

Toxiproxy simula particiones, latencia y cortes a medias, y §7.3 no pide nada de eso: pide caídas.
Además añade un contenedor y un salto de red a cada conexión. Descartada mientras ningún escenario
necesite una partición.

### D — Acortar el timeout de saga en la pila (por ejemplo, 10 s)

La saga estancada no tendría que tocar SQL. A cambio, una caída de Postgres de más de 10 s acabaría
con órdenes `CANCELLED(SAGA_TIMEOUT)` en vez de `CONFIRMED`, y los otros escenarios probarían una
configuración que nadie despliega. Descartada.

### E — Acortar el backoff del outbox y los escalones

`OutboxAtomicityIT` lo hace (`max-backoff=2s`) porque prueba una sola pieza. Aquí la suite iría
varias veces más rápido, pero dejaría de demostrar lo que afirma: que el sistema se recupera solo
**con la configuración real**. Descartada.

## Consecuencias

**Positivas**

- Cada escenario de §7.3 tiene un test que puede fallar. Los que dependen de dónde cae el fallo
  fuerzan una parte determinista: órdenes creadas con el broker parado, mensajes acumulados con el
  consumo en pausa, o una métrica que se espera ver subir antes de levantar Postgres: el fallo
  `transient` del consumidor, o el timeout de conexión de Hikari en la publicación. Así ninguno
  pasa en verde sin haber roto nada.
- El interceptor alcanza la ventana entre commit y ack de forma exacta y repetible, sin tocar código
  de producción.
- Los tiempos de recuperación que mide la suite son los de producción.

**Negativas**

- **Cerrar un contexto es un apagado ordenado, no un `kill -9`.** Los listeners terminan y
  confirman lo que tienen en curso. A la saga estancada le basta con que payment falte más que el
  umbral, y eso sí se reproduce. La muerte a mitad de un mensaje la cubre el interceptor.
- **El interceptor aborta un canal, no el proceso.** El publicador del outbox y los demás
  consumidores del servicio siguen vivos. Para el mensaje en cuestión el broker ve lo mismo: un
  canal cerrado con una entrega sin ack.
- **"Postgres caído" es una caída global.** Una sola instancia aloja las tres bases (ADR-007), así
  que no se puede probar que un servicio sobrevive a la caída de la base de otro.
- **Es lenta, y un fallo tarda en reportarse.** Con el backoff real, un escenario de recuperación
  espera hasta 3 min antes de fallar. Los dos de Postgres esperan además los 30 s del
  `connectionTimeout` de Hikari para ver el primer fallo. Esos minutos se descuentan de los 2.000 al mes.
- **El proxy envuelve el dispatcher en todos los contextos del e2e**, incluidos `HappyPathIT` y
  `CompensationIT`, aunque allí está desarmado. Si cambia la firma de `dispatch`, el interceptor
  falla al arrancar la pila en vez de quedarse sin efecto.

## Cuándo revisitar esta decisión

- Cuando existan las imágenes de la 4.6 y el `docker compose` de la demo arranque los servicios:
  entonces se puede añadir un escenario con `docker kill` de un servicio de verdad (alternativa B).
- Cuando el job `chaos` pase de 10 min, o cuando consuma más de un tercio de los minutos del mes.
- Cuando un escenario necesite una partición de red o latencia y no una caída (alternativa C).

## Referencias

- `docs/PLAN.md` §7.3 (escenarios), §9 (jobs de CI), §9.1 (minutos de Actions)
- ADR-007 (una instancia de Postgres), ADR-010 (clasificación de errores), ADR-016 y ADR-017
  (timeout de saga, reembolso y lápida)
- Spring AMQP, *Message Listener Container Configuration*: con `acknowledge-mode: manual`, un
  mensaje sin confirmar vuelve a la cola cuando se cierra su canal
