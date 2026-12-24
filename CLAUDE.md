# OrderFlow

Backend event-driven de procesamiento de órdenes. 4 servicios que se coordinan por eventos en
RabbitMQ. El objetivo del repo es **demostrar garantías de mensajería**: outbox transaccional,
idempotencia, retry/DLQ y saga con compensación. El dominio es pobre a propósito.

Plan completo: `docs/PLAN.md`. Decisiones: `docs/adr/`. Configuración de agentes: `docs/AGENTS.md`.

## Stack

Java 21 · Spring Boot 3.5.16 · Gradle Kotlin DSL multi-módulo · PostgreSQL 17 · RabbitMQ 4.3 ·
Flyway · Testcontainers · Micrometer/OpenTelemetry → Jaeger · Prometheus + Grafana.

## Módulos

- `libs/common-events` — DTOs de evento (records) + sobre CloudEvents. Sin Spring web ni JPA.
- `libs/common-messaging` — outbox, `IdempotentHandler`, topología AMQP, retry/DLQ, propagación de traza.
- `libs/common-testing` — `AbstractIntegrationTest` (Testcontainers), fixtures, helpers de Awaitility, reglas de ArchUnit.
- `services/{order,inventory,payment,notification}-service` — cada uno con
  `domain/` (Java puro) → `application/` (casos de uso, `@Transactional`) → `infrastructure/`.

## Comandos

- Build completo: `./gradlew build`
- Un módulo: `./gradlew :services:order-service:test`
- Un test: `./gradlew :services:order-service:test --tests "*OutboxAtomicity*"`
- Caos (lento): `./gradlew chaosTest`
- Formato: `./gradlew spotlessApply`
- Infra local: `docker compose -f infra/docker-compose.yml up -d`
- Front de prueba: http://localhost:8180 (`web/`, ADR-027; los cambios se ven al recargar)
- UI de RabbitMQ: http://localhost:15672 · Jaeger: http://localhost:16686 · Grafana: http://localhost:3000 ·
  Prometheus: http://localhost:9090 · Mailpit: http://localhost:8025

Los tests de integración necesitan **Docker Desktop arrancado** (Testcontainers).

## Invariantes — violarlos es un bug, no una cuestión de estilo

1. Un evento **nunca** se publica dentro de un `@Transactional` de negocio. Se escribe en
   `outbox_event` en la misma transacción y lo publica el `OutboxPublisher`.
2. Todo listener pasa por `IdempotentHandler`. La marca en `processed_message` y el efecto de
   negocio comitean en la **misma** transacción.
3. `acknowledge-mode: manual` siempre. `default-requeue-rejected: false` siempre. Nunca auto-ack.
4. `domain/` no importa Spring, JPA, Jackson ni AMQP. Lo verifica ArchUnit: `domain/` solo depende
   del JDK y de sí mismo (`ArquitecturaTest` de cada servicio, ADR-026).
5. Ningún servicio accede a la BD de otro. `common-events` solo comparte DTOs de evento, jamás entidades.
6. Cero H2. Todo test que toque SQL usa Testcontainers con Postgres real. El plugin de convención
   rechaza H2, HSQLDB y Derby en cualquier classpath (ADR-026).
7. Las migraciones Flyway ya aplicadas son inmutables: se corrige con una nueva `V{n+1}__`.
8. Los errores se clasifican: `Transient` → escalón de retry; `Permanent` → DLQ inmediata.
   Un JSON malformado no se reintenta.
9. Sin secretos en el repo. Credenciales por variables de entorno.
10. Dinero en `BigDecimal` / `numeric(12,2)`. Tiempo en `Instant` / `timestamptz`.
    Nunca `double` para dinero, nunca `LocalDateTime` sin zona.

## Convenciones

- Eventos: `<agregado>.<hecho>.v<n>` en minúsculas (`order.created.v1`). El `type` es la routing key.
- Tests de integración `*IT.java`; unitarios `*Test.java`; caos con `@Tag("chaos")`.
- Commits convencionales: `feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `chore:`.
- Rama por tarea, PR contra `main`. Nunca commit directo a `main`.
- Records para DTOs y eventos. Inyección por constructor, nunca `@Autowired` en campos. Sin Lombok.
- Nombres de test: `metodo_condicion_resultadoEsperado`.

## Cómo trabajar conmigo

- Antes de escribir un mecanismo nuevo, propón el diseño en pocas líneas y espera aprobación.
- Un PR = una tarea del sprint (`docs/PLAN.md` §10). No agrupes tareas.
- Todo mecanismo llega con su test de integración. Un test que no puede fallar no cuenta.
- En código asíncrono: Awaitility con timeout explícito, nunca `Thread.sleep`.
- Si una decisión tiene alternativas reales, escribe el ADR **antes** de implementar.
- No aflojes una aserción ni deshabilites un test para que pase la suite. Repórtalo.
- Al final de cada prompt da un resumen muy breve de los subagentes, hooks y skills usados.
  Los datos reales los inyecta el hook `prompt-context` al inicio del turno: úsalos, no la memoria.
  Si no se usó ninguno, dilo.
