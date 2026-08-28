# ADR-007 — Cada servicio tiene su base de datos, todas en una única instancia de Postgres

- **Estado:** Aceptada
- **Fecha:** 2026-08-26
- **Contexto del sprint:** S1, tarea 1.10 de `docs/PLAN.md` §10 (implementado en 1.1)
- **Requisitos que atiende:** RNF-11, RNF-12

## Contexto

La regla de oro de §2.2 es que ningún servicio lee la base de otro: ni un `JOIN`, ni una entidad
JPA compartida. Sin esa frontera, cuatro servicios que se comunican por eventos son un monolito
distribuido — lo peor de los dos mundos y justo lo que el repo argumenta en contra.

La restricción práctica es el entorno: todo corre en **Docker Desktop sobre Windows**, con 4
servicios Spring Boot, el broker, Jaeger, Prometheus y Grafana compitiendo por la misma RAM. El
riesgo "4 servicios en local no arrancan por RAM" está registrado en §12.

Hay entonces dos preguntas separadas que conviene no mezclar: **cómo se aísla el dato** y **cuántos
procesos de base de datos se ejecutan**.

## Decisión

Cuatro bases de datos lógicas (`order_db`, `inventory_db`, `payment_db`, `notification_db`), cada
una con **su propio usuario** y con `CONNECT` revocado a `PUBLIC`, todas dentro de **una sola
instancia** de Postgres 17. El aislamiento lo impone el motor: `order_user` no puede conectarse a
`inventory_db` aunque el código lo intente.

## Alternativas consideradas

### A — Una instancia de Postgres por servicio (4 contenedores)

Es lo que se haría en producción: aislamiento real de fallos, de recursos y de versión. Se descarta
porque multiplica por cuatro la RAM dedicada a bases de datos en una máquina que ya va justa, y
porque **no aporta nada a lo que el repo demuestra**: la tesis es sobre garantías de mensajería, no
sobre topología de despliegue de bases de datos. El coste sería real y el beneficio, narrativo.

### B — Un esquema por servicio dentro de una única base

Aún más barato. Se descarta por un motivo concreto: con esquemas, la frontera depende del
`search_path` y de la disciplina de quien escribe la consulta. Un `JOIN` entre esquemas funciona y
nadie se entera hasta que hay que separar los servicios. Con bases y usuarios distintos, el intento
falla con `permission denied` — la frontera pasa de ser una convención a ser verificable, y de
hecho está verificada.

### C — Una base compartida por los cuatro servicios

Descartada sin discusión: es el monolito distribuido. Se menciona porque es lo que ocurre por
defecto cuando nadie toma esta decisión de forma explícita.

## Consecuencias

**Positivas**

- El aislamiento es una propiedad del motor, no una regla en un documento. Comprobado en la tarea
  1.1: conectar `order_user` a `inventory_db` responde *"User does not have CONNECT privilege"*.
- Cada servicio tiene su propio historial de Flyway y evoluciona su esquema sin coordinarse con los
  demás (invariante 7).
- Un solo contenedor de base de datos deja RAM para los cuatro servicios y para la observabilidad,
  que es lo que se ve en el vídeo y en las capturas.
- Las credenciales por servicio salen por variables de entorno (RNF-12), sin secretos en el repo.

**Negativas**

- **Punto único de fallo compartido.** Si la instancia cae, caen los cuatro servicios a la vez. En
  un despliegue real cada servicio debería poder sobrevivir a la caída de la base de otro.
- **Limita la suite de caos.** El escenario "solo `payment-service` pierde su base" no se puede
  montar: parar el contenedor tumba las cuatro. La suite de §7.3 solo puede probar "Postgres caído"
  como fallo global, y esa es una diferencia real respecto a lo que se probaría en producción.
- **Sin aislamiento de recursos.** Comparten CPU, memoria, WAL y checkpoints: una carga de k6 sobre
  `order-service` puede degradar la latencia de `inventory-service` sin que haya relación funcional
  entre ambos. Cualquier medición de rendimiento por servicio hereda ese ruido.
- **Versión y mantenimiento acoplados.** Las cuatro bases suben de versión mayor a la vez.

## Cuándo revisitar esta decisión

- Al desplegar en un entorno con **SLO por servicio**: ahí el punto único de fallo deja de ser
  aceptable y toca separar instancias.
- Cuando un test de caos necesite tumbar la base de **un solo** servicio para probar aislamiento de
  fallos.
- Cuando el perfil de carga de un servicio empiece a degradar de forma medible a otro.

## Referencias

- `docs/PLAN.md` §2.2 (regla de oro), §4 (modelo de datos por servicio)
- `infra/postgres/init-databases.sh` — creación de las 4 bases, los 4 usuarios y el `REVOKE CONNECT`
