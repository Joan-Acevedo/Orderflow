# ADR-000 — Fijamos Spring Boot 3.5.16 y el wrapper de Gradle en 8.14.5

- **Estado:** Aceptada
- **Fecha:** 2026-08-22
- **Contexto del sprint:** S0, tarea 0.5 de `docs/PLAN.md` §10
- **Requisitos que atiende:** RNF-09, RNF-10 (indirectamente: fija la base del build sobre la que
  se resuelven las versiones de Testcontainers y del validador de JSON Schema)

## Contexto

El proyecto arranca con Temurin 21.0.11 LTS ya instalado y un presupuesto total de **~67 h en
5 semanas** (13–15 h/semana). Ese número es el que decide: cada hora depurando incompatibilidades
de versión sale de las 67 y no se invierte en outbox, idempotencia, retry/DLQ y saga, que son el
valor del repo.

Estado verificado el 2026-08-21/22 contra Maven Central y la documentación oficial:

- Spring Boot publicado: **4.1.1** estable, **4.2.0-M1** milestone, y la línea 3.5 en **3.5.16**.
- Gradle publicado: **9.7.1**.
- La documentación del plugin de Gradle de Spring Boot 3.5 dice literalmente: *"Spring Boot's
  Gradle plugin requires Gradle 7.x (7.6.4 or later) or 8.x (8.4 or later) and can be used with
  Gradle's configuration cache."* Gradle 9 **no** está soportado por esta línea de Boot.

Es decir: hay una sola decisión real (la línea de Spring Boot) y la versión de Gradle es su
consecuencia, no una elección independiente.

## Decisión

El proyecto usa **Spring Boot 3.5.16**. El wrapper de Gradle queda fijado en **8.14.5**, dentro
del rango soportado por el plugin de Boot 3.5.

## Alternativas consideradas

### A — Spring Boot 4.1.1 (la última estable)

Es la última estable, se ve más moderno en el README de un portafolio y Spring Framework 7 es el
futuro de la plataforma. Descartada porque Spring Framework 7 cambia APIs, y las librerías de
terceros que este proyecto necesita —Resilience4j, ShedLock y el propio soporte de Testcontainers—
van por detrás de los lanzamientos de Boot. Además, la mayoría del material de referencia y de las
respuestas en internet están escritos contra la línea 3.x. Con 67 h de presupuesto, el riesgo de
gastar horas en incompatibilidades de versión en vez de en los mecanismos de mensajería no se
justifica: el objetivo es demostrar outbox, idempotencia, retry/DLQ y saga, no estrenar la versión
del framework.

### B — Spring Boot 3.5.x con Gradle 9.7.1

Mantener la línea 3.5 pero subir el wrapper al Gradle actual. Descartada porque quedaría fuera del
rango soportado por el plugin de Boot 3.5 (7.6.4+ u 8.4+): funcionaría por accidente hasta que
dejara de hacerlo, y los fallos de un plugin fuera de su rango soportado son oscuros y caros de
depurar — exactamente el tipo de gasto que este presupuesto no absorbe.

## Consecuencias

**Positivas**

- Ecosistema compatible sin fricción: Resilience4j, Testcontainers, springdoc y el BOM de Spring
  Boot resuelven versiones entre sí sin intervención manual.
- El BOM de Boot 3.5.16 gestiona JUnit, AssertJ, Jackson, Flyway, Micrometer y Testcontainers. El
  version catalog del repo solo declara lo que el BOM no cubre, así que hay menos versiones que
  mantener.
- La línea 3.5 sigue recibiendo mantenimiento y es la que más se encuentra en el mercado freelance
  hoy, que es el público objetivo del portafolio.
- El wrapper se instaló verificando el SHA-256 del `gradle-wrapper.jar` contra el publicado por
  Gradle (coincidió), y `gradle/wrapper/gradle-wrapper.properties` fija `distributionSha256Sum`,
  así que cualquier clon valida la distribución antes de ejecutarla.

**Negativas**

- El repo no muestra Spring Framework 7 ni las novedades de Boot 4, que es justo lo que un revisor
  técnico podría esperar de un proyecto fechado en 2026. Se compensa con este ADR: saber por qué
  **no** usaste lo último también es criterio, pero hay que dejarlo escrito o parece
  desconocimiento.
- Arrastra el wrapper a Gradle 8.14.5 cuando ya existe 9.7.1: dos versiones mayores de retraso en
  la herramienta de build, y sin acceso a las mejoras de la línea 9.x.
- Cuando se migre a Boot 4 habrá que hacer dos saltos a la vez (Boot 3.5→4.x y Gradle 8→9), que es
  más arriesgado que haberlos hecho por separado.
- Queda deuda técnica explícita, anotada en el roadmap del README.

## Cuándo revisitar esta decisión

- Cuando Resilience4j, ShedLock y el soporte de Testcontainers de Spring Boot tengan versiones
  estables probadas contra Boot 4.x.
- Cuando la línea 3.5 se acerque al fin de su soporte.
- Si el proyecto se retoma como base para trabajo freelance real, donde la vida útil pesa más que
  las 67 h iniciales.

## Referencias

- <https://docs.spring.io/spring-boot/3.5/gradle-plugin/index.html> — versiones de Gradle soportadas
  por el plugin de Boot 3.5.
- <https://services.gradle.org/versions/current> — versión actual de Gradle (9.7.1 el 2026-08-22).
