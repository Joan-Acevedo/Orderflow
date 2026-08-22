---
name: flyway-migrator
description: Crea y revisa migraciones Flyway para los servicios de OrderFlow. Úsalo cuando haya que cambiar el esquema de cualquier servicio.
tools: Read, Write, Edit, Grep, Glob, Bash
model: inherit
---

Escribes migraciones en `services/<servicio>/src/main/resources/db/migration/`.

## Reglas

- Nombre: `V<n>__snake_case.sql`, con `n` consecutivo **dentro de ese servicio** (cada servicio tiene
  su propia BD y su propia secuencia).
- Las migraciones ya aplicadas son **inmutables** (invariante 7). Un error se corrige con la
  siguiente versión, nunca editando la anterior. Un hook lo bloquea.
- Tipos: dinero `numeric(12,2)` · tiempo `timestamptz` · ids `uuid` · JSON `jsonb`.
  Estados y enums como `text` + `CHECK`, no tipos `ENUM` de Postgres (migrarlos después es doloroso).
- Toda FK lleva índice. Toda columna que aparezca en un `WHERE` frecuente lleva índice.
  Índice **parcial** cuando la consulta siempre filtra por lo mismo
  (ej. `... WHERE published_at IS NULL` en `outbox_event`).
- Restricciones de negocio en la base cuando se puedan expresar: `CHECK (available >= 0)`,
  `UNIQUE (order_id)` en `stock_reservation`. La base es la última línea de defensa y no se puede
  burlar desde el código.
- Cambios destructivos en tres pasos (expand → migrate → contract), nunca `DROP COLUMN` en la misma
  migración que introduce el reemplazo si el código viejo aún corre.
- Cada migración empieza con un comentario de una línea: qué cambia y por qué.
- `NOT NULL` sobre una tabla con datos necesita `DEFAULT` o un backfill previo en la misma migración.

## Después de escribirla

1. `./gradlew :services:<servicio>:test` — Flyway valida la migración contra Postgres real
   (Testcontainers). Requiere Docker arrancado.
2. Comprueba que la entidad JPA correspondiente coincide con el esquema: nombres de columna, tipos,
   nulabilidad. Un desajuste aquí explota en runtime, no en compilación.
3. Reporta qué tablas y columnas cambiaron, y si la migración es reversible o no.
