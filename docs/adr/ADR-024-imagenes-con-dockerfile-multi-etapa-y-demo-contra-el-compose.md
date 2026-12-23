# ADR-024 — Los servicios se empaquetan con un Dockerfile multi-etapa que compila dentro de Docker, y la demo corre contra esas imágenes en el compose

- **Estado:** Aceptada
- **Fecha:** 2026-12-23
- **Contexto del sprint:** S4, tarea 4.6 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-11 (`docker compose up` levanta el sistema), DoD de §13 ("`docker
  compose up` levanta todo y `tools/demo/demo.sh` corre los 4 flujos")

## Contexto

La 4.6 pide `tools/demo/demo.sh` con el flujo feliz y tres de fallo, **contra las imágenes reales**.
Es lo único que el e2e en la JVM (2.7) no cubre: el empaquetado. Hoy no hay imágenes:

- El compose solo trae infraestructura. Prometheus raspa los servicios en `host.docker.internal` y
  k6 llega a order-service por el mismo camino, los dos "hasta la 4.6" (ADR-021, ADR-023).
- Son 4 servicios Boot 3.5.16 en un monorepo Gradle 8.14.5, con dos librerías compartidas y un
  `buildSrc`. La toolchain pide un JDK 21 local y no lo descarga.
- Quien clona el repo para verlo puede tener Docker y no tener JDK 21.
- §12 ya apunta el riesgo de que los 4 servicios no quepan en la RAM de un portátil.
- Git Bash en Windows no trae `jq`.

Se eligieron los tres flujos de fallo: uno por mecanismo del repo. Tarjeta rechazada (compensación),
broker parado (outbox) y mensaje envenenado (DLQ al primer intento). Quedó fuera un `docker kill`
de payment-service: el timeout de saga lleva cada corrida a unos 4 min.

## Decisión

**Un solo `Dockerfile`, en la raíz, para los cuatro servicios.**

- La etapa `build` (`eclipse-temurin:21-jdk`) corre `gradlew bootJar` de los cuatro en un solo
  `RUN`, con la caché de Gradle montada por BuildKit. Después extrae cada jar por capas con
  `-Djarmode=tools extract --layers`.
- La etapa final (`eclipse-temurin:21-jre-alpine`) recibe `ARG SERVICE` y copia las cuatro capas de
  ese servicio. Corre sin root y con `-XX:MaxRAMPercentage`.
- La etapa `build` no depende del argumento. BuildKit la construye una vez y la comparten las
  cuatro imágenes.

**El compose construye y arranca los servicios en el `up` por defecto.**

- Cada servicio tiene `build:` e `image: orderflow/<servicio>:local`, healthcheck sobre
  `/actuator/health` y `mem_limit: 768m`.
- Lleva `pull_policy: never`: `up` construye las imágenes que faltan sin intentar descargarlas de un
  registro donde no están. Tras cambiar código, `up --build`.
- Se configuran con las variables de entorno que sus `application.yml` ya leen, apuntando a
  `postgres`, `rabbitmq`, `jaeger` y `mailpit`.
- Solo order-service publica puerto: el 8181, la API. Los otros tres solo sirven actuator a
  Prometheus por la red del compose.
- Prometheus y k6 dejan `host.docker.internal` y llegan a los servicios por su nombre.

**`tools/demo/demo.sh` levanta la pila (`up -d --wait`) y corre los cuatro flujos.**

- **Feliz.** La orden llega a `CONFIRMED`. El POST repetido con la misma `Idempotency-Key` devuelve
  la misma orden, y Mailpit tiene sus emails.
- **Tarjeta rechazada (`.13`).** La orden acaba `CANCELLED(CARD_DECLINED)` y el stock vuelve a su
  valor.
- **Broker parado.** El POST responde 201 y el evento queda pendiente en `outbox_event`, contado
  por `orderflow_outbox_pending`. Al arrancar el broker, la orden se confirma sola.
- **Mensaje envenenado.** Un JSON cortado, publicado por la API de management, llega a la DLQ con
  `x-retry-count=0`. Se ve con el peek de `/api/v1/admin/dlq`.

Cada flujo tiene un plazo. El script sale con un código distinto de 0 si alguno no llega a su
desenlace, así que también sirve de smoke test del empaquetado. Con `ORDERFLOW_DEMO_SKIP_UP=1` usa la
pila como está, sin `up`: así se ve fallar con un servicio en pausa. Lee el JSON con expresiones
regulares de bash, y el stock y el outbox con `psql` dentro del contenedor de Postgres, como
`tools/k6/run.sh` (ADR-023).

Todas las órdenes piden `SKU-DEMO`, que el script repone antes de cada corrida, igual que `run.sh`
hace con `SKU-LOAD`. Así la demo no gasta los SKU sembrados por Flyway.

## Alternativas consideradas

### A — `bootBuildImage` (buildpacks de Paketo)

Da imágenes sin root y con calculadora de memoria sin escribir un Dockerfile. Se descarta porque la
lanza Gradle: hace falta JDK en el host y el compose no puede construirlas. Además, el builder de
Paketo es una descarga de más de 1 GB.

### B — Jib

Construye sin daemon y con capas finas. Se descarta por lo mismo que A: necesita JDK y Gradle en el
host, y el compose no la construye. Además, añade un plugin fuera del BOM de Boot con otra versión
que mantener.

### C — Dockerfile que copia el jar construido en el host

Es lo más rápido para iterar: Gradle compila en local con su caché incremental. Se descarta porque
son dos pasos y nada obliga a darlos juntos. Una imagen construida con un jar viejo pasa
desapercibida, y ese desajuste de empaquetado es justo lo que la tarea quiere hacer visible.

### D — `pull_policy: build`: construir en cada `up`

Evitaría correr la demo contra una imagen vieja. Se descartó al probarla. Cada construcción lleva
una atestación con su fecha, así que la imagen cambia de id aunque salga entera de la caché, y el
compose 5.2 recrea los cuatro contenedores en cada `up`. Pasa incluso con `provenance: false` y
`SOURCE_DATE_EPOCH`, que con `docker build` sí dejan el id fijo.

### E — Servicios en un perfil del compose (`app`)

Evitaría que un servicio arrancado desde el IDE choque con su contenedor. Se descarta porque §13
pide que `docker compose up` levante todo. Además, Prometheus tendría que raspar dos juegos de
destinos y la mitad saldrían caídos siempre.

## Consecuencias

**Positivas**

- Con Docker basta: `docker compose up --build` desde un clon limpio construye y arranca el sistema.
- La demo prueba la configuración por variables de entorno, las capas del jar, el arranque sin root
  y la reconexión real al broker. Ningún test en la JVM ve nada de eso.
- Las capas separan las dependencias del código: recompilar un servicio cambia solo su última capa.
- El escenario `docker kill` que ADR-018 dejó pendiente ya tiene procesos que matar.

**Negativas**

- **La primera construcción es lenta.** Tarda 114 s en esta máquina (94 s de Gradle), porque
  descarga Gradle y todas las dependencias dentro de Docker. La caché de BuildKit las conserva, pero
  `docker builder prune` las borra.
- **No hay recompilación incremental por servicio.** Cualquier cambio en el código invalida la
  etapa `build` y recompila los cuatro: 93 s con la caché de Gradle caliente. Las imágenes pesan
  entre 359 y 416 MB.
- **Una imagen vieja sigue sirviendo hasta un `up --build`.** Es el precio de descartar la
  alternativa D.
- **Para arrancar un servicio desde el IDE hay que parar su contenedor.** Si no, order-service choca
  en el 8181. Y Prometheus raspa el contenedor, no el proceso del IDE.
- **Las cifras de `docs/carga-k6.md` se midieron con los servicios en el host.** No son
  comparables con una corrida contra contenedores con límite de memoria.
- **La demo cambia la pila.** Para el broker unos 20 s, así que no se corre con k6 en marcha. Además,
  cada corrida deja un mensaje envenenado en dos DLQ. La alerta `DeadLetterQueueBacklog` salta
  a partir de la 11.ª corrida, hasta un `docker compose down -v`.
- **El healthcheck incluye la base y el broker.** Con el broker parado, los cuatro servicios salen
  `unhealthy`, aunque los procesos sigan sanos.
- **En la red del compose, un broker parado no rechaza la conexión.** El publicador del outbox
  espera a conectar hasta el timeout del cliente, 60 s por defecto, y la fila no suma intentos
  mientras tanto. Por eso la demo comprueba la métrica de pendientes y no el backoff. Fijar
  `spring.rabbitmq.connection-timeout` cambia la configuración de los servicios y queda para otra
  tarea.
- **Memoria.** Con `mem_limit: 768m` y el heap al 75 %, un heap lleno más lo que no es heap rozaría
  el límite. No llegó a pasar. Durante la demo, los servicios usaron de 195 a 324 MiB. En una
  corrida completa de k6 contra los contenedores (11 min, 5251 órdenes), el pico fue de 244 a 360
  MiB, sin ningún contenedor muerto por memoria.
- **Leer JSON con expresiones regulares depende del orden de los campos.** Jackson serializa los
  records en el orden en que se declaran sus componentes. Si se reordena `OrderEventResponse`, el
  timeline de la demo deja de leerse.

## Cuándo revisitar esta decisión

- Cuando el CI tenga que construir las imágenes: el smoke test de RNF-11 o el caos con `docker
  kill`. Ahí pesan los minutos de una construcción en frío.
- Cuando un servicio se despliegue fuera de local: registro, multi-arquitectura, firma.
- Si la construcción con la caché caliente tarda más que `./gradlew build`.

## Referencias

- [Spring Boot 3.5 — Efficient container images](https://docs.spring.io/spring-boot/3.5/reference/packaging/container-images/efficient-images.html)
- [Dockerfile — `RUN --mount=type=cache`](https://docs.docker.com/reference/dockerfile/#run---mounttypecache)
