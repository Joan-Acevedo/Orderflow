# ADR-026 — `domain/` se vigila con una regla de ArchUnit de lista blanca, y las bases embebidas con una restricción de Gradle que rechaza todas sus versiones

- **Estado:** Aceptada
- **Fecha:** 2026-12-24
- **Contexto del sprint:** cierre del repositorio, `docs/PLAN.md` §13 (fuera de las tareas de §10)
- **Requisitos que atiende:** RNF-10, e invariantes 4 y 6 de `CLAUDE.md`

## Contexto

El repo afirma dos comprobaciones que no existen:

- **El invariante 4 de `CLAUDE.md`** dice que `domain/` no importa Spring, JPA, Jackson ni AMQP, y
  que «lo verifica ArchUnit». ArchUnit no es una dependencia del proyecto. Solo aparece en un
  comentario de `gradle/libs.versions.toml` («Sprint 2 → archunit»).
- **La trazabilidad de §11 del plan** dice que RNF-10 (cero H2) lo prueba un «test de
  arquitectura». Tampoco existe.

El README ya admite lo primero en *Limitaciones conocidas*.

Lo que existe es el hook `check-invariants`, que busca texto en cada fichero que Claude edita:
`import org.springframework`, `jakarta.persistence` o `com.fasterxml` bajo `/domain/`, y
`jdbc:h2:` u `org.h2.` en cualquier sitio. Tiene tres huecos:

- no corre en CI;
- no corre cuando una persona edita un fichero;
- su lista negra deja pasar casi todo lo demás: el cliente de RabbitMQ (`com.rabbitmq`),
  Micrometer, Resilience4j, el contrato de eventos (`com.orderflow.events`, que lleva anotaciones
  de Jackson) o una clase de `application/`.

Lo que hay hoy en el código:

- **Los cuatro `domain/` suman 23 clases, y ninguna importa nada fuera de `java.*`.** Tampoco el
  contrato de eventos: los servicios traducen en `application/`, y lo dicen en un comentario
  («El dominio no importa el contrato de eventos (invariante 4): la traducción vive aquí»).
- **El riesgo de H2 no es que una clase nombre `org.h2`.** Si una base embebida está en el
  classpath y falta `spring.datasource.url`, Boot usa la base embebida sin avisar
  (`DataSourceProperties.determineUrl`). Lo que hay que impedir es que el driver llegue al
  classpath, aunque ninguna clase lo nombre.
- **JUnit es la 5.12.2 que fija el BOM de Boot 3.5.16.** ArchUnit 1.4.2 y posteriores declaran
  `junit-platform-engine` 1.14, y Gradle la impondría sobre la del BOM a todos los tests del repo.
  ArchUnit 1.4.1 declara la 1.12.2.

## Decisión

**1. Una regla de ArchUnit de lista blanca.** Las clases de `com.orderflow..domain..` solo dependen
de `java..` y de `com.orderflow..domain..`.

- La regla vive en `common-testing` (`ReglasDeArquitectura.DOMINIO_PURO`).
- Cada servicio la ejecuta sobre sus clases de producción, sin los tests, en su `ArquitecturaTest`.
- ArchUnit 1.x falla una regla que no encuentra ninguna clase (`failOnEmptyShould`). Así, un
  paquete mal escrito da rojo en vez de un verde vacío.
- `ReglasDeArquitecturaTest` comprueba que la regla detecta un dominio que usa Spring y uno que
  depende de `application/`.

**2. Una restricción de Gradle que rechaza las bases embebidas.** El plugin de convención añade a
`implementation` una restricción `rejectAll()` sobre:

- `com.h2database:h2`;
- `org.hsqldb:hsqldb`;
- `org.apache.derby:derby` y `derbytools`.

Son las bases que Boot sabe embeber. De `implementation` heredan los classpaths de compilación,
ejecución y test, también el de `chaosTest`, en todos los módulos presentes y futuros. Si una de
esas bases entra, directa o transitivamente, Gradle no resuelve el classpath y el build se para con
el motivo escrito en `because`.

**3. ArchUnit queda en 1.4.1** y se anota en el catálogo por qué no subirla, como ya se hace con
Resilience4j y ShedLock.

## Alternativas consideradas

### A — Lista negra: Spring, JPA, Jackson y AMQP, que es lo que dice el invariante

Es la lectura literal. Se descarta porque deja pasar lo mismo que el hook: el contrato de eventos
con sus anotaciones de Jackson, Micrometer, o una dependencia de `domain/` hacia `application/`.
La lista blanca coincide con lo que el código ya hace, y no hay que tocar ni una clase.

### B — Un módulo de Gradle por dominio

El compilador no dejaría importar nada fuera de lo declarado. Es la garantía más fuerte. Se
descarta por el coste: serían ocho módulos de servicio en lugar de cuatro, y habría que mover 23
clases para un invariante que hoy se cumple entero.

### C — Quedarse con el hook

No cuesta nada más. Se descarta porque solo ve lo que edita Claude, y no corre en CI.

### D — H2 con una regla de ArchUnit sobre `org.h2..`

Así las dos comprobaciones serían reglas de ArchUnit. Se descarta porque mira el código, no el
classpath. El riesgo es el driver presente, que Boot usa sin que ninguna clase lo nombre.

### E — H2 con un test JUnit por módulo que busque el driver en el classpath

Sería un test de verdad, que sale en el informe. Se descarta porque serían siete copias, y un
módulo nuevo que no tenga la suya queda fuera. La restricción vive en el plugin de convención, y
cualquier módulo nuevo la hereda.

### F — `exclude(group = "com.h2database")` en todas las configuraciones

Gradle quitaría la dependencia sin decir nada. Se descarta porque quien añade H2 no se entera:
su test falla después por otra cosa, lejos de la causa.

## Consecuencias

**Positivas**

- **Las dos afirmaciones del repo pasan a ser ciertas, y en el build:** el invariante 4 de
  `CLAUDE.md` y la fila de RNF-10. Corren en CI y para cualquiera, no solo cuando edita Claude.
- **La regla de `domain/` cierra también lo que el invariante no nombraba:** el contrato de
  eventos, Micrometer y la dirección de las capas.
- **Una base embebida no llega ni a compilar.** El mensaje dice qué módulo la pidió y por qué está
  prohibida.

**Negativas**

- **Cada servicio necesita su `ArquitecturaTest`.** Un quinto servicio sin él no tiene la regla. La
  restricción de Gradle se hereda sola; la regla de ArchUnit, no.
- **La lista blanca es más estricta que el invariante escrito.** Un dominio que quiera una librería
  sin framework, como una de dinero o las anotaciones de nulabilidad de JSpecify, tendrá que
  cambiar la regla. Es deliberado, pero cuesta.
- **La restricción de Gradle no es un test.** No sale en el informe de tests, y falla al resolver,
  con un mensaje de Gradle. No hay ninguna prueba automática de que falle. Un test con TestKit en
  `buildSrc` no correría con `./gradlew build`. Se comprobó a mano, añadiendo H2 a un servicio, y
  así se cuenta en el PR.
- **Solo cubre las bases que Boot sabe embeber.** Una base embebida distinta, como SQLite, no está
  en la lista.
- **ArchUnit queda fijado en 1.4.1** hasta que Boot suba JUnit.
- **El motor de ArchUnit entra en el classpath de test de todos los módulos que usan
  `common-testing`,** también de los que no tienen reglas. No ejecuta nada en ellos.

## Cuándo revisitar esta decisión

- **Si el dominio necesita una librería que no es del JDK.** Se añade a la lista blanca con su
  motivo. No se pasa a lista negra.
- **Cuando el BOM de Boot suba JUnit a 5.14,** o con Boot 4 y JUnit 6. Entonces se sube ArchUnit.
- **Al añadir un servicio.** Necesita su `ArquitecturaTest`.
- **Si se quiere otra regla de capas,** por ejemplo que `application/` no dependa de
  `infrastructure/`. Va en el mismo `ReglasDeArquitectura`.

## Referencias

- `CLAUDE.md`, invariantes 4 y 6 · `docs/PLAN.md` §7.1, §11 (RNF-10) y §13
- ArchUnit, *User Guide*: https://www.archunit.org/userguide/html/000_Index.html
- Gradle, *Rich versions* (`rejectAll`):
  https://docs.gradle.org/current/userguide/rich_versions.html
- Spring Boot, `DataSourceProperties.determineUrl` (la URL embebida por defecto)
