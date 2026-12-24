# ADR-008 — La versión va en el `type`, solo lo incompatible sube a `.v2`, y en la transición las dos versiones de un hecho comparten `id`

- **Estado:** Aceptada
- **Fecha:** 2026-12-23
- **Contexto del sprint:** S4, tarea 4.9 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-09

## Contexto

Los diez eventos del catálogo están en `.v1` y ninguno ha cambiado de versión. §3.3 del plan fijó
la idea, y cuatro ADR la citan como si ya estuviera escrita: ADR-009, ADR-015, ADR-016 y ADR-020.

Lo que existe y condiciona la decisión:

- **El `type` es la routing key:** `<agregado>.<hecho>.v<n>`. Inventario y payment se enlazan a
  tipos exactos. La saga se enlaza a `inventory.#` y `payment.#`, y notification a `order.#`. Esas
  dos colas reciben cualquier tipo nuevo de su familia sin tocar la topología. Lo descartan con ack
  y **sin marca** en `processed_message`.
- **Los contratos.** `EventData` es una interfaz sellada: el catálogo se conoce al compilar. Cada
  tipo tiene su JSON Schema en `contracts/`, con `required` y `additionalProperties: false`.
  `ContractComplianceTest` serializa un ejemplar de cada evento y lo valida contra su schema.
  También falla si un tipo no tiene schema o si un schema no tiene tipo.
- **El lector.** `EventJson` ignora los campos desconocidos (`FAIL_ON_UNKNOWN_PROPERTIES`
  apagado). Los records rechazan un campo obligatorio nulo en su constructor compacto. Jackson
  rechaza un valor de enum que no conoce. `ErrorClassifier` trata los dos fallos como permanentes,
  así que el mensaje va a la DLQ al primer intento.
- **Los mensajes viven más que un despliegue.** Un mensaje puede esperar en un escalón hasta
  12 min 35 s, y en la DLQ hasta que alguien haga el replay. El lector de mañana va a recibir
  mensajes de ayer.
- **Ya hubo un cambio compatible, y fue a medias.** ADR-009 añadió `amount` y `currency` a
  `inventory.reserved.v1`, pero el record los exige no nulos. Un payment actualizado que recibiera
  un `inventory.reserved.v1` anterior, desde un escalón o desde la DLQ, lo habría mandado a la DLQ.
  No pasó porque no había nada desplegado.

Al escribir el ADR salieron tres cosas que §3.3 dejaba mal o sin decidir:

1. **§3.3 y el README dicen que `ContractComplianceTest` rompe el build ante un cambio incompatible
   sin nueva versión.** No es así. El test compara el DTO con el schema del mismo commit. Si alguien
   renombra un campo en los dos a la vez, pasa.
2. **La transición de §3.3 procesa el mismo hecho dos veces.** §3.3 publica `.v1` y `.v2` como dos
   eventos, con dos `id`. Cualquier consumidor que acepte las dos versiones aplica el hecho dos
   veces, porque `processed_message` deduplica por `message_id` y no las reconoce como el mismo:
   - un consumidor enlazado con `order.created.*`, la opción que §3.3 ofrece;
   - la saga o notification, en cuanto aprendan la `.v2`.
3. **El campo `traceparent` del sobre no sirve para nada.** order-service crea el primer evento sin
   él, y el job de timeout también. El resto de servicios copia el del evento de entrada. En
   producción siempre es `null`, y con `NON_NULL` nunca se ha serializado. ADR-019 y ADR-020
   dejaron la decisión para aquí.

## Decisión

**1. La versión va en el `type`, y el sobre no se versiona con ella.** `specversion` versiona el
sobre (CloudEvents 1.0) y `.v<n>` versiona el `data`.

**2. Solo un cambio incompatible para el lector sube a `.v2`.** El lector es un consumidor que
todavía no se ha actualizado, o uno actualizado que recibe un mensaje de antes del cambio.

| Cambio | ¿Compatible? | Por qué |
|---|---|---|
| Añadir un campo a `data` | **Sí.** El DTO y el schema cambian en el mismo PR. | El lector viejo lo ignora. El record no lo valida como obligatorio, porque el lector nuevo recibirá mensajes viejos sin él. |
| Añadir o quitar un atributo de extensión del sobre que nadie lee | **Sí** | CloudEvents pide ignorar las extensiones desconocidas, y `EventJson` lo hace. |
| Quitar o renombrar un campo de `data`, o cambiar su tipo, formato o unidad | No → `.v2` | El constructor del record lo rechaza, o el lector lee otra cosa: un booleano ausente se lee `false` sin error. |
| Cambiar el significado de un campo sin tocar su forma | No → `.v2` | El schema pasa y el lector se equivoca sin enterarse. |
| Añadir un valor a un enum (`payment.failed.v1.reason`, `inventory.reservation_failed.v1.reason`) | No → `.v2` | El lector viejo manda a la DLQ cada evento que lo lleve. |
| Pasar a opcional un campo obligatorio | No → `.v2` | El record del lector lo exige. |

**3. Durante la transición, las dos versiones de un hecho comparten `id`.** El productor escribe el
`.v1` y el `.v2` en la misma transacción, como dos filas del outbox con el mismo `id` de sobre,
correlación y causación. Un consumidor puede aceptar las dos. La primera que llega produce el
efecto. La segunda es un duplicado para `processed_message`, como cualquier otro (ADR-006). Los
pasos:

1. El productor publica las dos versiones, con un schema y un record por versión.
2. Cada consumidor añade la `.v2` sin quitar la `.v1`, en el orden que se quiera.
3. Cuando ningún consumidor lea solo `.v1`, el productor deja de publicarla.
4. Cuando no quede `.v1` en colas, escalones ni DLQ, los consumidores quitan su manejo y su enlace.
   El catálogo pierde el record y el schema.

**Precondición:** un consumidor que no maneja un tipo lo descarta sin marcar su `id`. Si lo marcara,
el gemelo que no entiende bloquearía al que sí entiende. La saga y notification ya lo hacen así.
Lo comprueban `OrderTimelineIT` (`saga_gemeloDeUnaVersionQueNoConoce_noImpideAplicarLaQueConoce`) y
`NotificationIT`.

**4. Las reglas de la tabla quedan atadas a cómo lee el mapper.** `EventCompatibilityTest`
(common-events) comprueba cinco cosas:

- que un campo nuevo en `data` se ignora;
- que una extensión del sobre se ignora;
- que un valor de enum desconocido se rechaza;
- que un campo obligatorio ausente se rechaza;
- que un booleano ausente se lee `false` sin avisar. Por eso quitarlo también es incompatible.

Si alguien activa `FAIL_ON_UNKNOWN_PROPERTIES` o `READ_UNKNOWN_ENUM_VALUES_AS_NULL`, el build se
lo dice. Ningún test detecta un cambio incompatible hecho a la vez en el DTO y el schema. Eso lo
para la revisión del diff de `contracts/`: en un schema `.vN` publicado solo se añaden
propiedades.

**5. El campo `traceparent` del sobre se quita, sin `.v2`.** Nunca viajó con valor, y un mensaje que
lo traiga se sigue leyendo. La traza viaja en el header AMQP (ADR-019). El contexto de cada fila lo
guarda `outbox_event.headers` (ADR-020).

## Alternativas consideradas

### A — Versión fuera del `type`, en `dataschema` o en un header

La routing key sería `order.created`, y el lector elegiría al deserializar. Así un solo enlace
recibiría todas las versiones. Se descarta por tres motivos:

- el broker ya no separa versiones, y un consumidor estricto recibe lo que no entiende;
- la DLQ, los logs y las métricas muestran el `type`, y dejarían de distinguirlas;
- el `.v1` ya está en los diez eventos, las colas, el timeline y el dashboard.

### B — Transición con un `id` por versión (lo que decía §3.3)

Cada versión sería un evento con su propio `id`, que es la lectura literal de CloudEvents. Se
descarta porque un consumidor que acepte las dos versiones aplica el hecho dos veces. Habría que
deduplicar por clave de negocio en cada handler, y la saga y el timeline no tienen una que sirva
para todos los eventos.

### C — Los consumidores primero, sin publicar dos versiones

Los consumidores aprenden la `.v2`, y después el productor cambia de golpe. En un monorepo con un
solo despliegue es lo más simple. Se descarta porque el orden de los despliegues pasaría a ser la
garantía. Si el productor cambia antes que el último consumidor, la saga o notification descartan
el `.v2` con ack, y el hecho se pierde sin alerta. Con gemelos, ningún orden de despliegue pierde
un hecho.

### D — Un registro de schemas con comprobación de compatibilidad, o comparar cada schema con el de `main` en CI

Detectaría el cambio incompatible sin `.v2`, que hoy solo para la revisión. Se descarta en esta
tarea, que tenía una hora:

- un registro (Apicurio, Confluent) es infraestructura nueva para diez eventos y un solo autor;
- comparar con `main` necesita el historial de git en CI y un diff de JSON Schema que distinga
  añadir de quitar.

Queda en *Cuándo revisitar*.

### E — Que `traceparent` sea la traza inicial, como pide la extensión de CloudEvents

Para varios saltos, la extensión *Distributed Tracing* pide llevar «the trace information of the
starting trace». order-service lo rellenaría al crear, y los demás ya lo copian. Se descarta por
tres motivos:

- la traza ya es una sola gracias al header y al outbox (ADR-020), y esto sería un segundo portador
  que puede contradecir al primero;
- el job de timeout no tiene la traza inicial, y guardarla en `orders` pediría una migración;
- la propia extensión dice que no sustituye a los headers de trazado del protocolo.

### F — Dejar `traceparent` como está

Hoy no cuesta nada. Se descarta porque cada llamada pasa un parámetro que siempre es `null`, y cada
servicio lo copia. Tres IT comprueban esa copia con un valor que en producción nunca existe, así
que no prueban nada.

## Consecuencias

**Positivas**

- **Pasar a `.v2` no depende del orden de los despliegues.** Lo que lo hace seguro es la
  deduplicación que ya existe, sin una pieza nueva.
- **Las reglas de compatibilidad tienen test.** Antes vivían en un comentario de `EventJson`.
- **El sobre lleva solo los atributos que se usan,** y ningún test comprueba un valor que no
  existe.

**Negativas**

- **Durante una transición, el `id` es único por hecho y no por mensaje.** Esto estira la letra de
  CloudEvents, que pide `source` + `id` únicos «for each distinct event». Se trata a los dos gemelos
  como dos representaciones del mismo evento. La DLQ y los logs pueden mostrar dos mensajes con el
  mismo `message_id` y distinto `type`.
- **Gana el primer gemelo que llega.** Mientras el productor siga publicando `.v1`, un consumidor
  que acepta las dos versiones puede aplicar el `.v1`. Así que no puede depender de lo que solo
  trae la `.v2` hasta el paso 3.
- **La precondición la cumple cada listener por su cuenta,** no `common-messaging`. Un consumidor
  nuevo que marque antes de mirar el tipo rompería la transición. Lo detectaría la revisión, o un
  test como el de la saga.
- **Un cambio incompatible sin `.v2` solo lo para la revisión.** Con esto se corrige lo que decían
  §3.3 y el README.
- **Un valor nuevo de un enum cuesta una `.v2` entera.** Ya pesó dos veces. ADR-015 dejó a dos
  consumidores atados al enum de pagos. ADR-016 descartó reutilizar `payment.failed.v1` para el
  timeout, en parte por esto.
- **Mientras dura una transición, el productor escribe dos filas por hecho** y el tráfico de ese
  tipo se duplica.
- **Los schemas describen lo que emite el productor, no lo que debe aceptar un lector.** Con
  `additionalProperties: false`, un consumidor externo que validara con ellos rompería con cada
  campo añadido. Ningún servicio valida al consumir.
- **Quitar `traceparent` toca siete ficheros de servicio y una veintena de llamadas en los tests,**
  sin cambiar un byte de lo que viaja.

## Cuándo revisitar esta decisión

- **Con la primera `.v2` real.** Habrá que escribir el procedimiento como runbook y probar con un
  IT que las dos versiones con el mismo `id` producen un solo efecto en cada consumidor, y que un
  replay de la `.v1` desde la DLQ, después del paso 3, todavía se procesa.
- **Cuando haya un consumidor fuera del repo o un segundo equipo.** La revisión deja de bastar: toca
  la alternativa D, y publicar para los lectores schemas sin `additionalProperties: false`.
- **Si un tercer valor de enum pide otra `.v2`.** Entonces conviene pasar esos motivos a texto con
  valores documentados, como ya son `inventory.released.v1.reason` y `order.cancelled.v1.reason`, o
  dar al enum un valor por defecto (`@JsonEnumDefaultValue`).
- **Si un consumidor necesita la traza inicial en el cuerpo,** por ejemplo uno que no lea headers
  AMQP. Entonces se vuelve a la alternativa E. Añadir la extensión es un cambio compatible.

## Referencias

- `docs/PLAN.md` §3.1 (sobre), §3.2 (catálogo), §3.3 (versionado), §8.1 (traza)
- ADR-006 (semántica de entrega), ADR-015, ADR-016, ADR-019, ADR-020
- CloudEvents 1.0, atributo `id`: «Producers MUST ensure that `source` + `id` is unique for each
  distinct event». https://github.com/cloudevents/spec/blob/main/cloudevents/spec.md
- CloudEvents, extensión *Distributed Tracing*: «is not intended to replace the protocol specific
  headers for tracing».
  https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/distributed-tracing.md
