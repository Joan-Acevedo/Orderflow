# ADR-014 — El circuit breaker del gateway solo cuenta como fallo lo que dice que el gateway no está sano, y el circuito abierto es un tercer desenlace

- **Estado:** Aceptada
- **Fecha:** 2026-12-21
- **Contexto del sprint:** S3, tarea 3.5 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-07 (el retry no debe martillar una dependencia caída)

## Contexto

Desde la 3.2, un timeout del gateway lanza `GatewayUnavailableException` y el mensaje recorre los
cuatro escalones (5 s + 30 s + 2 min + 10 min). Con el gateway caído, **cada** cobro lo llama cinco
veces, y cada llamada espera la latencia del proveedor con una transacción de Postgres abierta. El
plan (§5.3) pide un circuit breaker de Resilience4j con `slidingWindowSize=20`,
`failureRateThreshold=50`, `waitDurationInOpenState=10s` y
`permittedNumberOfCallsInHalfOpenState=3`.

Hay cuatro restricciones que condicionan cómo montarlo:

- **El gateway no lanza: devuelve.** `PaymentGateway.charge` devuelve un `GatewayOutcome` sellado,
  y el timeout es `Declined(GATEWAY_TIMEOUT)`. Por defecto, Resilience4j solo cuenta excepciones,
  así que, sin hacer nada más, el circuito no se abriría nunca.
- **No todo `Declined` es un gateway enfermo.** `CARD_DECLINED` e `INSUFFICIENT_FUNDS` son
  respuestas correctas de un proveedor sano.
- **El circuito abierto no es un desenlace del cobro.** No dice que el cobro fallara: dice que no
  se intentó. Igual que el timeout, no puede emitir `payment.failed.v1` (ADR-010), porque eso
  compensaría una orden que nadie ha intentado cobrar.
- **La versión del starter.** `resilience4j-spring-boot3` 2.4.0 declara `micrometer-core` 1.16.0.
  Gradle resuelve el conflicto quedándose con la versión más alta, así que pasaría por encima del
  1.15.12 que fija el BOM de Boot 3.5.16 (ADR-000). La 2.3.0 pide 1.10.0, y ahí gana el BOM.

## Decisión

Un decorador, `CircuitBreakingPaymentGateway`, implementa el puerto `PaymentGateway` y envuelve al
simulador. Cuentan como fallo los `Declined` con motivo reintentable y las excepciones; los
rechazos de tarjeta cuentan como éxito. Con el circuito abierto, el decorador devuelve un tercer
caso del tipo sellado, `GatewayOutcome.NotAttempted`, y `ChargePaymentService` lo convierte en
`GatewayUnavailableException`: es transitorio y va al escalón de retry. Se usa
`resilience4j-spring-boot3` **2.3.0**.

La regla de qué es un fallo vive en el decorador (`cuentaComoFallo`) y se registra como
`recordResult` con un `CircuitBreakerConfigCustomizer`. Los números van en el YAML, y el arranque
falla si falta la instancia `payment-gateway`: el registro daría un circuito con la configuración
por defecto sin avisar.

Dos valores que el plan no fija, y que aquí se escriben explícitos:

- `minimum-number-of-calls: 20`. El valor por defecto es 100, y solo funciona porque Resilience4j
  lo recorta al tamaño de la ventana; escribirlo evita que alguien lo descubra depurando.
- `automatic-transition-from-open-to-half-open-enabled: true`. Sin él, el circuito sigue en OPEN
  hasta que llega la siguiente llamada, y la métrica de estado diría "abierto" durante una hora de
  noche sin tráfico.

## Alternativas consideradas

### A — La anotación `@CircuitBreaker` con AOP

Es lo que enseña la documentación del starter. Se descarta porque añade `spring-boot-starter-aop`
solo para esto, funciona por proxy (una llamada interna a la clase se lo salta sin avisar) y el
fallback se enlaza por el nombre del método en un `String`. El decorador hace lo mismo en una clase
corta que se prueba con un `new`, sin Spring.

### B — Contar como fallo solo las excepciones, o todos los `Declined`

Solo excepciones es el comportamiento por defecto: el circuito no se abriría nunca, porque el
timeout es un valor. Todos los `Declined` lo abriría con una oleada de tarjetas rechazadas (un lote
de tarjetas caducadas, un ataque de prueba de tarjetas) y bloquearía los cobros buenos contra un
gateway que funciona.

### C — Dejar subir la `CallNotPermittedException`

Funciona sin tocar el dominio: el `ErrorClassifier` ya trata como transitorio lo que no conoce. Se
descarta porque mete un tipo de Resilience4j en la capa de aplicación, porque el `switch` sobre el
tipo sellado no obligaría a nadie a pensar en ese caso y porque el `x-exception-class` de la DLQ
diría `io.github.resilience4j…` en vez de la excepción del dominio. `GatewayOutcome` ya anunciaba
desde la 2.3 este tercer caso.

### D — `resilience4j-spring-boot3` 2.4.0

Es la última. Se descarta por el conflicto de Micrometer del contexto. Forzar 1.15.12 con una
restricción haría correr `resilience4j-micrometer` 2.4.0 contra un Micrometer más viejo que aquel
contra el que se compiló, que es el sentido del desajuste que nadie prueba. La 2.3.0 se compiló
contra Boot 3.0 y Micrometer 1.10, por debajo de lo que trae el BOM.

## Consecuencias

**Positivas**

- Con el gateway caído, tras 20 llamadas se deja de llamar durante 10 s. Los mensajes siguen
  recorriendo los escalones, pero cada intento rechazado vuelve al instante, sin retener una
  conexión de Postgres durante la latencia del proveedor (la transacción se abre y se revierte en
  milisegundos).
- `resilience4j.circuitbreaker.state{name="payment-gateway", state}` da el estado del circuito sin
  código propio. Con `not.permitted.calls` se ve cuántos intentos rechazó.
- El compilador obliga a tratar el circuito abierto: un `switch` que lo olvide no compila.

**Negativas**

- **Un intento rechazado gasta un escalón igual que uno fallido.** Si el gateway sigue caído más de
  12 min 35 s, el mensaje llega a la DLQ como hoy, y puede que sin haber llegado nunca al gateway.
  Su `x-exception-message` dice "circuito abierto" y el replay de ADR-013 lo devuelve a su cola.
- **El circuito es de cada proceso.** Con varias réplicas, cada una necesita sus 20 llamadas para
  abrirlo, y un reinicio lo devuelve a CLOSED. Al gateway le llegan hasta 20 llamadas por réplica
  antes de que todas se callen.
- **Un proveedor que rechace tarjetas por un bug propio no abre el circuito.** Es el precio de la
  alternativa B: el decorador no distingue un rechazo legítimo de uno erróneo.
- **En HALF_OPEN pasan 3 llamadas; el resto, con hasta 8 hilos de consumo, se rechaza** y vuelve al
  escalón de retry aunque el gateway ya esté sano.
- **La versión queda por detrás de la última.** Fijar la 2.3.0 en el catálogo pide un comentario
  que explique por qué, o el primer Dependabot que la suba reintroducirá el conflicto.
- **La transición automática a HALF_OPEN usa un hilo planificador** compartido por los circuitos
  del proceso. Las pruebas que dependen del estado tienen que cerrar el circuito con
  `transitionToClosedState()`: `reset()` no cancela la transición ya programada, que saltaría
  después sobre el circuito que otra prueba abrió a propósito.
- **`resilience4j-core` 2.3.0 declara `kotlin-stdlib`** sin usarlo: ninguna clase de los jars de
  Resilience4j lo referencia. Se excluye en `payment-service`, porque con Kotlin en el classpath
  Spring activa sus rutas de Kotlin (`KotlinDetector`) en un servicio que no tiene una línea de
  Kotlin. Si una versión futura lo usara de verdad, fallaría al arrancar con
  `NoClassDefFoundError`.

## Cuándo revisitar esta decisión

- **Cuando el gateway sea un cliente HTTP real.** El timeout pasará a ser una excepción, que
  Resilience4j cuenta sin predicado, y entonces importarán `slowCallDurationThreshold` y el
  `TimeLimiter`, que el simulador no necesita.
- **Cuando se migre a Spring Boot 4** (ADR-000): toca `resilience4j-spring-boot4` y la versión deja
  de estar atada a Micrometer 1.15.
- **Cuando aparezcan en la DLQ mensajes con "circuito abierto"** tras caídas del gateway más cortas
  que los escalones. Significaría que `waitDurationInOpenState` y los TTL de los escalones están
  mal alineados.
- **Cuando haya más de una réplica de `payment-service`** y el gateway note el aprendizaje por
  separado.

## Referencias

- `docs/PLAN.md` §5.3 (reintentos y circuit breaker), §8.2 (métricas)
- ADR-010 (clasificación de errores): por qué el circuito abierto es transitorio
- ADR-013 (replay de la DLQ): la salida de un mensaje que agotó los escalones con el circuito abierto
- <https://resilience4j.readme.io/docs/circuitbreaker> — configuración y `recordResult`
