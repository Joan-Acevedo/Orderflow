# syntax=docker/dockerfile:1
#
# Imagen de los cuatro servicios de OrderFlow (tarea 4.6, ADR-024). Un solo Dockerfile:
#
#   docker build --build-arg SERVICE=order-service -t orderflow/order-service:local .
#
# El compose (infra/docker-compose.yml) construye los cuatro con este archivo. Para hacerlo basta
# con Docker: la compilación ocurre dentro, con el JDK de la etapa `build`.

# ---------------------------------------------------------------------------------------------------
# build: compila los cuatro servicios y extrae cada jar por capas.
#
# No depende de SERVICE a propósito: las cuatro construcciones del compose comparten esta etapa, y
# BuildKit la ejecuta una sola vez.
# ---------------------------------------------------------------------------------------------------
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src

# Primero lo que define el build, después el código. Gradle no cachea por capas de Docker, pero así
# el orden se lee como el de un proyecto Gradle.
COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle/ gradle/
COPY buildSrc/ buildSrc/
# settings.gradle.kts incluye e2e-tests: Gradle necesita su script para configurar el proyecto,
# aunque aquí no se compile ni un test
COPY e2e-tests/build.gradle.kts e2e-tests/
COPY libs/ libs/
COPY services/ services/

# La caché de Gradle (wrapper y dependencias) vive fuera de la imagen y sobrevive entre builds.
# `sh gradlew`: el bit de ejecución no sobrevive a un checkout en Windows.
RUN --mount=type=cache,target=/root/.gradle \
    sh gradlew --no-daemon --console=plain bootJar

# Capas de Boot 3.5 (jarmode=tools): dependencias, loader, snapshots y aplicación por separado.
# Cambiar el código de un servicio solo cambia su última capa. El jar `-plain` es el de las clases
# sin dependencias, que usa e2e-tests: no es ejecutable.
RUN for servicio in order-service inventory-service payment-service notification-service; do \
        jar="$(find "services/$servicio/build/libs" -name '*.jar' ! -name '*-plain.jar')"; \
        java -Djarmode=tools -jar "$jar" extract --layers --application-filename app.jar \
            --destination "/layers/$servicio" || exit 1; \
    done

# ---------------------------------------------------------------------------------------------------
# Imagen final: solo el JRE y las capas de un servicio.
# ---------------------------------------------------------------------------------------------------
FROM eclipse-temurin:21-jre-alpine

ARG SERVICE
# Falla al construir y no al arrancar si alguien olvida el argumento
RUN test -n "$SERVICE" || (echo "falta --build-arg SERVICE=<servicio>" >&2; exit 1)

RUN addgroup -S orderflow && adduser -S -G orderflow orderflow
WORKDIR /app

# De la que menos cambia a la que más: dependencias, loader, snapshots, código
COPY --from=build /layers/${SERVICE}/dependencies/ ./
COPY --from=build /layers/${SERVICE}/spring-boot-loader/ ./
COPY --from=build /layers/${SERVICE}/snapshot-dependencies/ ./
COPY --from=build /layers/${SERVICE}/application/ ./

USER orderflow

# El heap sale del límite de memoria del contenedor (mem_limit en el compose), no de la RAM del host.
# Forma exec: java es el PID 1 y recibe el SIGTERM de `docker stop` para el apagado ordenado.
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "app.jar"]
