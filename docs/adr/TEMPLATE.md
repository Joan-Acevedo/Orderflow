# ADR-NNN — <decisión en una línea, en presente y afirmativo>

- **Estado:** Propuesta | Aceptada | Sustituida por ADR-NNN | Obsoleta
- **Fecha:** YYYY-MM-DD
- **Contexto del sprint:** S<n>, tarea <id> de `docs/PLAN.md` §10
- **Requisitos que atiende:** RF-xx, RNF-xx

## Contexto

El problema concreto, con las restricciones **reales** del proyecto: números, límites de tiempo,
versiones, lo que ya existe. Nada de generalidades sobre el patrón.

Si la decisión nació de un error o de una medición, dilo aquí con el dato.

## Decisión

Qué se hace. En presente, afirmativo, sin condicionales. Una o dos frases.

## Alternativas consideradas

Mínimo dos, y con el motivo **real** del descarte. Si el motivo fue "no me daba el tiempo" o
"no lo domino todavía", eso se escribe: es una razón de ingeniería válida y honesta.

### A — <nombre>

Qué es · por qué se descartó.

### B — <nombre>

Qué es · por qué se descartó.

## Consecuencias

**Positivas**

- ...

**Negativas** *(obligatorio, y específico)*

- ...

> "Añade complejidad" no vale. "`FOR UPDATE SKIP LOCKED` rompe el orden estricto entre eventos
> del mismo agregado" sí. Si no encuentras ninguna consecuencia negativa, no has entendido
> la decisión todavía.

## Cuándo revisitar esta decisión

La condición concreta y observable que invalidaría la elección. Ejemplos:
"cuando la saga pase de 4 pasos", "cuando el lag del outbox supere 5 s en p95",
"cuando Spring Boot 4 sea la versión mínima de las librerías que usamos".

## Referencias

- Enlaces a documentación, benchmarks o issues. Sin tutorial del patrón: se enlaza y punto.
