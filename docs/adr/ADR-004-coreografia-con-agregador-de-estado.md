# ADR-004 — La saga es una coreografía de eventos, y `order-service` la observa sin dar órdenes

- **Estado:** Aceptada
- **Fecha:** 2026-12-22
- **Contexto del sprint:** S3, tarea 3.9 de `docs/PLAN.md` §10. La decisión es del plan (§2.4) y
  rige desde la 2.2; este ADR la registra con lo que costó en el Sprint 3.
- **Requisitos que atiende:** RF-04, RF-05, RF-09, RF-11, RF-12

## Contexto

La saga de una orden tiene tres pasos hacia delante: reservar stock (`inventory-service`), cobrar
(`payment-service`) y confirmar (`order-service`). Hay dos caminos de compensación:

- `payment.failed.v1`: inventario devuelve el stock y la orden se cancela (3.6, ADR-015);
- el timeout de saga, con `order.timed_out.v1`: inventario devuelve el stock o deja una lápida, y
  payment reembolsa o deja la suya (3.7 y 3.7b, ADR-016 y ADR-017).

Hay dos formas de coordinarla. En una **coreografía**, cada servicio reacciona a los hechos de los
demás y nadie dirige. En una **orquestación**, un coordinador manda órdenes a cada participante
(reservar, cobrar) y avanza con sus respuestas.

El plan eligió coreografía antes de escribir código, por tres razones: tres pasos, un solo camino
de compensación y una tesis que se apoya en el acoplamiento por eventos (§0, problema 4). Este ADR
se escribe después de cuatro tareas que complicaron la saga: el desorden (3.2b), la compensación
por pago fallido (3.6) y el timeout (3.7 y 3.7b). La segunda razón ya no se cumple: hay dos caminos de compensación, y el del timeout sale de dos
estados distintos. Por eso el ADR anota lo que la coreografía ha costado en esas tareas, para que
el punto de inflexión se pueda medir.

## Decisión

La saga es una coreografía sobre `orderflow.events`:

| Servicio            | Reacciona a                                                   | Emite                                                                                 |
|---------------------|---------------------------------------------------------------|---------------------------------------------------------------------------------------|
| `inventory-service` | `order.created.v1`, `payment.failed.v1`, `order.timed_out.v1` | `inventory.reserved.v1`, `inventory.reservation_failed.v1`, `inventory.released.v1`   |
| `payment-service`   | `inventory.reserved.v1`, `order.timed_out.v1`                 | `payment.succeeded.v1`, `payment.failed.v1`, `payment.refunded.v1`                    |
| `order-service`     | `inventory.#`, `payment.#`                                    | `order.created.v1`, `order.confirmed.v1`, `order.cancelled.v1`, `order.timed_out.v1`  |

`order-service` es el **agregador de estado**, no un orquestador. Consume de vuelta los eventos de
los demás para mover la máquina de §4.4 y escribir el timeline (RF-12), pero no le dice a nadie qué
hacer. Todo lo que publica son hechos de su propio agregado. También `order.timed_out.v1`: dice
"la orden venció", y cada servicio decide por su cuenta qué compensar (ADR-016).

La regla que mantiene la coreografía: **ningún evento nombra a su destinatario ni le pide una
acción**. Si hace falta un `*.requested` o un `ReleaseStock`, la saga ya es una orquestación, y
hay que decidirlo aquí y no colarlo en un evento.

## Alternativas consideradas

### A — Orquestación con `order-service` como gestor de la saga

`order-service` mandaría una orden a cada participante (reservar, cobrar, liberar, reembolsar) y
avanzaría con sus respuestas. Su máquina de estados sería el flujo entero, en un solo sitio.

Visto desde el Sprint 3, habría ahorrado dos piezas:

- **ADR-009.** `inventory.reserved.v1` lleva `amount` y `currency`, que no son de inventario,
  porque payment los necesita y no tiene otra fuente. Un orquestador mandaría la orden de cobro con
  el importe leído de su propia base.
- **La mitad de ADR-011.** Payment no cobraría hasta que el orquestador hubiera aplicado la
  reserva, así que la respuesta del cobro nunca llegaría antes que la de la reserva. Los eventos
  adelantados desaparecerían. Los tardíos no: una respuesta que vuelve de un escalón después del
  timeout sigue llegando tarde.

**No** habría ahorrado las lápidas ni el cerrojo consultivo de ADR-016 y ADR-017. Una orden de
reservar que espera en un escalón de retry corre la misma carrera contra la cancelación que hoy
corre `order.created.v1`. Esa carrera viene de combinar mensajes asíncronos con un timeout, y
existe con cualquiera de los dos estilos.

Se descarta porque lo que cuesta cae sobre lo que el repo quiere demostrar:

- **El orquestador conoce a todos los participantes y su orden.** Añadir un paso obliga a tocarlo.
  Hoy, `notification-service` se engancha con un binding (`order.#`) sin tocar a ningún productor
  (§2.2).
- **Añade cuatro contratos que solo sirven a quien los ejecuta** (reservar, cobrar, liberar,
  reembolsar). Un hecho como `payment.failed.v1` sirve a consumidores que todavía no existen.
- **`order-service` pasa a ser imprescindible para avanzar.** Si está caído, la saga se para
  entera. Hoy, inventario y payment avanzan sin él, y la orden se pone al día cuando vuelve
  consumiendo lo acumulado en `q.order.saga`.

### B — Un motor de workflows (Temporal)

Temporal da ejecución durable, temporizadores, reintentos con backoff y el historial de cada saga
en su UI. Resolvería de serie el timeout (3.7), la escalera de reintentos (3.2) y la visibilidad
del flujo. Se descarta por dos motivos:

- **Sustituye justo los mecanismos que el repo existe para demostrar** (§0): outbox, escalones de
  retry y job de timeout. La demo pasaría a ser "Temporal lo hace", que es cierto pero no enseña
  nada de mensajería.
- **Añade un servidor con su propia base al `docker-compose`**, cuando la RAM de cuatro servicios
  en local ya es un riesgo del plan (§12). También añade un modelo de programación (workflows
  deterministas, actividades) que no cabía en las cinco semanas del plan.

### C — Coreografía sin agregador de estado

Nadie consume de vuelta los eventos de la saga. Se descarta porque `GET /orders/{id}` y el timeline
(RF-12) necesitan un dueño del estado de la orden. El timeout (RF-11) también necesita saber en qué
estado está parada cada orden.

## Consecuencias

**Positivas**

- **Añadir un consumidor es un binding.** `notification-service` recibe `order.#` sin que cambie
  ningún productor, y `payment.refunded.v1` llegó a `q.order.saga` por `payment.#` sin tocar la
  topología (ADR-017).
- **Cada servicio avanza su paso con solo el broker y su base** (payment, además, con el gateway).
  Ninguno espera una orden de otro para actuar.
- **El catálogo es de hechos** (`order.created`, `payment.failed`…), que se pueden consumir para
  cosas que hoy no existen, como analítica o notificaciones.

**Negativas**

- **El flujo no está escrito en ningún sitio ejecutable.** Para saber qué le pasa a una orden hay
  que juntar tres listeners, los bindings de `OrderflowTopology` y la máquina de §4.4. El mapa son
  §2.2–2.4 y §4.4 de `docs/PLAN.md`, que se desactualizan sin que falle ningún test. Ya ha pasado:
  hasta esta tarea, la tabla de §2.2 no decía que `order-service` publica `order.timed_out.v1` ni
  que inventario lo consume.
- **Los eventos arrastran contexto que no es suyo** (ADR-009). `inventory.reserved.v1` reenvía el
  importe a payment. Cada paso nuevo que necesite datos de la orden engorda los eventos de en
  medio.
- **El agregador ve los eventos en desorden**, y para tratarlo hace falta la clasificación de
  ADR-011: a tiempo, adelantado o tardío. Un adelantado gasta escalones de retry y en las métricas
  parece un error.
- **La compensación del timeout está repartida en tres servicios.** `order-service` publica el
  vencimiento, inventario decide si libera o deja una lápida, y payment decide si reembolsa o deja
  la suya. Ninguno sabe si los otros terminaron. La orden llega a `CANCELLED` cuando vuelve el
  stock, sin saber nada del reembolso. `order-service` descarta `payment.refunded.v1`, así que el
  timeline no lo muestra. Si el reembolso acaba en la DLQ, la orden sigue `CANCELLED` y el cliente
  sigue cobrado, y solo la DLQ lo muestra (ADR-017).

## Cuándo revisitar esta decisión

- **Cuando la saga llegue a cuatro pasos hacia delante** (hoy son tres). El plan pone la inflexión
  en torno a cinco; el cuarto es el momento de medirla. Antes también si un paso nuevo necesita
  datos de la orden que tendrían que viajar en eventos ajenos (el criterio de ADR-009).
- **Cuando aparezca una rama de negocio**, como un cobro diferido o un envío que depende del
  importe. Hoy todas las ramas son de fallo.
- **Cuando haga falta un evento que pida algo** (`*.requested`, `ReleaseStock`). La saga ya sería
  una orquestación encubierta.
- **Cuando la orden tenga que saber si payment terminó de compensar**, por ejemplo para mostrar el
  reembolso o para no cerrarla hasta que se haga. Sería el primer caso en que el agregador espera a
  dos servicios.

La salida natural es la alternativa A: `order-service` ya tiene la máquina de estados, el job de
timeout y la base. Temporal (B), solo si los temporizadores y las ramas crecen más deprisa que el
tiempo para mantenerlos a mano.

## Referencias

- `docs/PLAN.md` §0 (tesis), §2.2 (responsabilidades), §2.4 (compensación), §4.4 (máquina de
  estados), §5.4 (saga, compensación y timeout)
- ADR-009 (contexto de saga en los eventos), ADR-011 (eventos adelantados y tardíos), ADR-015
  (compensación de stock), ADR-016 (timeout de saga), ADR-017 (reembolso y lápida de pago)
- Patrón Saga, coreografía y orquestación: https://microservices.io/patterns/data/saga.html
