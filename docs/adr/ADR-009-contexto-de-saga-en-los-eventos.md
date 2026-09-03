# ADR-009 — Cada evento de la saga lleva el contexto que el siguiente paso necesita

- **Estado:** Aceptada
- **Fecha:** 2026-08-30
- **Contexto del sprint:** S2, tarea 2.3 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-05

## Contexto

Al implementar `payment-service` aparece un hueco del plan. El servicio consume
`inventory.reserved.v1` y tiene que cobrar, pero ese evento —tal como lo define §3.2— lleva
`orderId`, `reservationId` y `lines[{sku, qty}]`: **no lleva el importe**. Y el importe hace
falta dos veces:

- El simulador de gateway decide el resultado **por monto** (§5.3: `.13` → `CARD_DECLINED`,
  `> 5000` → `GATEWAY_TIMEOUT`). Sin importe no hay reglas que evaluar.
- `payment.succeeded.v1` declara `amount` como campo obligatorio en su contrato.

El importe lo conoce `order-service` y viaja en `order.created.v1`, que `inventory-service` ya
consume. La pregunta es cómo llega hasta el tercer paso de la saga.

La restricción que decide es de calendario: los **escalones de retry no existen hasta la tarea
3.2**. Cualquier diseño que hoy dependa de reintentar un mensaje para funcionar, hoy no funciona:
manda el mensaje a la DLQ y la orden se queda colgada.

## Decisión

Los eventos de la saga transportan el contexto que el paso siguiente necesita para actuar solo.
En concreto, `inventory.reserved.v1` gana `amount` y `currency`, que `inventory-service` copia
del `order.created.v1` que está procesando.

Añadir campos es un cambio **compatible** (ADR-008): el contrato no sube a `.v2` y los
consumidores que no los conocen siguen funcionando, porque el mapper de eventos tiene
`FAIL_ON_UNKNOWN_PROPERTIES` desactivado.

## Alternativas consideradas

### A — `payment-service` mantiene su propia proyección del importe

Enlazar `q.payment.inventory-reserved` también a `order.created.v1` y guardar el importe al
verlo pasar, para usarlo al llegar `inventory.reserved.v1`.

Es la opción purista: cada servicio se queda con la proyección que necesita y ningún evento
carga datos que no son suyos. Se descarta por la **dependencia de orden entre dos eventos** que
introduce. Aunque la causalidad los ordena —inventory solo reserva después de que la orden
exista— la entrega no está garantizada en ese orden, y el caso de "llega el cobro y todavía no
sé el importe" solo se resuelve bien reintentando. El retry llega en la 3.2; hasta entonces ese
mensaje acabaría en la DLQ. Es la alternativa correcta **con** infraestructura de reintentos, no
sin ella.

### B — `payment-service` pregunta el importe a `order-service` por HTTP

Una llamada síncrona `GET /orders/{id}` antes de cobrar.

Se descarta porque contradice la tesis del repo. Introduce acoplamiento temporal —si
`order-service` está caído, el pago no se puede procesar— justo en el proyecto cuyo argumento es
que los servicios se coordinan por eventos y sobreviven a que sus vecinos se caigan. También
vuelve inútil el outbox en ese tramo: el dato viajaría fuera del mensaje.

## Consecuencias

**Positivas**

- Cada paso de la saga es autónomo: un solo mensaje trae todo lo necesario para actuar. No hay
  que correlacionar dos eventos ni mantener una proyección extra.
- Funciona hoy, sin depender de una pieza que no llega hasta el Sprint 3.
- El evento queda auto-descriptivo: al leerlo en la DLQ o en Jaeger se ve el importe en disputa
  sin ir a buscar la orden a otra base.

**Negativas**

- **`inventory-service` reenvía un dato del que no es dueño.** Si `order-service` cambia la
  semántica del importe (impuestos incluidos o no, por ejemplo), hay dos servicios que copian ese
  campo y solo uno lo entiende. El dueño del significado sigue siendo `order-service`.
- El evento crece con cada paso de la saga que necesite contexto. Con 3 pasos es despreciable;
  a partir de unos cuantos, `inventory.reserved.v1` acabaría arrastrando media orden.
- No hay una única fuente de verdad en tránsito: si el importe de la orden se corrigiera después
  de publicar el evento, el pago cobraría el valor viejo. En este dominio las órdenes son
  inmutables una vez creadas, así que el caso no se da; en uno donde sí se diera, esto sería un
  bug de consistencia.

## Cuándo revisitar esta decisión

Cuando exista la infraestructura de reintentos (tarea 3.2) **y** el evento haya crecido hasta
llevar campos que solo usa un paso lejano de la saga. En ese momento la alternativa A pasa a ser
viable y probablemente mejor: el "llega antes de tiempo" se clasifica como transitorio y el
escalón de retry lo resuelve solo.

También si aparece un cuarto o quinto paso: a partir de ahí conviene revisar ADR-004
(coreografía vs orquestación) antes que seguir engordando los eventos.

## Referencias

- `docs/PLAN.md` §3.2 (catálogo de eventos), §3.3 (versionado, ADR-008), §5.3 (simulador de pagos)
- `contracts/inventory.reserved.v1.json`
