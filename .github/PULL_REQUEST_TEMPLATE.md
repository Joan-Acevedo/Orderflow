# <tipo>: <qué hace este PR en una línea>

**Tarea del sprint:** `docs/PLAN.md` §10 → tarea `<id>`
**Requisitos que atiende:** RF-xx / RNF-xx

> Un PR = una tarea del sprint. Si estás marcando dos tareas, son dos PRs.

## Qué cambia y por qué

Dos o tres frases. El *por qué* importa más que el *qué*: el diff ya cuenta el qué.

## Cómo se verifica

El comando concreto que lo prueba y qué se espera ver:

```bash
./gradlew :services:<svc>:test --tests "*<Test>*"
```

## Invariantes (`CLAUDE.md`)

Marca solo lo que aplica a este PR. Si algo no aplica, bórralo — un checklist con todo
marcado por inercia no informa de nada.

- [ ] Ningún evento se publica dentro de un `@Transactional` de negocio; va a `outbox_event`
- [ ] Todo listener nuevo pasa por `IdempotentHandler`, y la marca comitea con el efecto
- [ ] Ack manual; el reject va al DLX y no vuelve a la cola
- [ ] `domain/` sigue sin importar Spring, JPA, Jackson ni AMQP
- [ ] Ningún servicio toca la base de otro; `common-events` solo comparte DTOs de evento
- [ ] Cero H2: los tests con SQL usan Testcontainers
- [ ] Las migraciones ya aplicadas no se han tocado; los cambios van en una `V{n+1}__`
- [ ] Errores clasificados en `Transient` / `Permanent`
- [ ] Sin secretos; credenciales por variables de entorno
- [ ] Dinero en `BigDecimal`; tiempo en `Instant` / `timestamptz`

## Tests

- [ ] Hay un test que **falla** si se revierte el cambio de producción
- [ ] En código asíncrono: Awaitility con timeout explícito, sin `Thread.sleep`
- [ ] Ningún test deshabilitado ni aserción aflojada para que pase la suite

## Documentación

- [ ] ADR escrito si hubo alternativas reales (`docs/adr/`)
- [ ] README / `docs/PLAN.md` actualizados si el cambio los contradice

## Notas para el revisor

Lo que te costó, lo que dudaste, lo que dejaste a medias a propósito.
Aquí es donde se ve el criterio.
