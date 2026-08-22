# Cómo montar los agentes de Claude Code para OrderFlow

> Documento de trabajo. Explica **qué es cada pieza**, **por qué existe** y **el contenido concreto** que le conviene a este proyecto.
> Verificado contra la documentación oficial el 2026-08-21.

---

## 1. Las cinco piezas y qué problema resuelve cada una

La estructura que te compartieron tiene 3 piezas. Hay 5, y conviene entenderlas por el problema que resuelven, no por el archivo:

| Pieza | Dónde vive | Quién la ejecuta | Qué problema resuelve |
|---|---|---|---|
| **CLAUDE.md** | raíz del repo | se carga en el contexto de cada sesión | *"No le tengo que repetir las reglas del proyecto en cada mensaje"* |
| **settings.json** | `.claude/` | el harness (la app) | permisos, variables de entorno y registro de hooks |
| **Hooks** | `.claude/hooks/` | **el harness**, no el modelo | *"Esto tiene que pasar SIEMPRE, no cuando el modelo se acuerde"* |
| **Subagentes** | `.claude/agents/` | el modelo, delegando | *"Esta tarea ensucia mi contexto o requiere otra especialidad"* |
| **Skills / comandos** | `.claude/skills/` o `.claude/commands/` | tú, escribiendo `/nombre` | *"Este procedimiento de 8 pasos lo repito cada semana"* |

La diferencia clave, y la que más cuesta al principio:

> **Un hook es determinista y obligatorio. Un subagente es una decisión del modelo.**
> Si algo *debe* pasar siempre (formatear, no dejar compilar roto, bloquear un `git push --force`), es un hook.
> Si algo requiere criterio (revisar un diseño, depurar un fallo), es un subagente o una skill.

---

## 2. CLAUDE.md — la pieza que más rendimiento da por línea escrita

Se carga **entero en cada sesión**, así que cada línea cuesta contexto. Regla: **hechos y reglas, no tutoriales**. Máximo ~120 líneas.

**Qué SÍ va:**
- comandos exactos del proyecto (`./gradlew :services:order-service:test`)
- mapa de módulos en 6 líneas
- **invariantes** que no se pueden violar nunca (aquí está el 80 % del valor)
- convenciones (paquetes, nombres de test, commits)
- qué NO hacer (los errores caros de este dominio)

**Qué NO va:** explicaciones de qué es el patrón outbox (eso es el README y los ADRs), historial de decisiones (eso son los ADRs), ni cosas que el modelo puede leer del código.

### Contenido propuesto para `CLAUDE.md`

```markdown
# OrderFlow

Backend event-driven de procesamiento de órdenes. 4 servicios que se coordinan por
eventos en RabbitMQ. El objetivo del repo es **demostrar garantías de mensajería**:
outbox transaccional, idempotencia, retry/DLQ y saga con compensación.
Plan completo: docs/PLAN.md. Decisiones: docs/adr/.

## Stack
Java 21 · Spring Boot 3.5.x · Gradle Kotlin DSL multi-módulo · PostgreSQL 17 ·
RabbitMQ 4.3 · Flyway · Testcontainers · Micrometer/OTel → Jaeger.

## Módulos
- `libs/common-events`     DTOs de evento (records) + sobre CloudEvents. Sin dependencias de Spring web/JPA.
- `libs/common-messaging`  outbox, IdempotentHandler, topología, retry/DLQ, propagación de traza.
- `libs/common-testing`    AbstractIntegrationTest (Testcontainers), fixtures.
- `services/{order,inventory,payment,notification}-service`
  Cada servicio: `domain/` (Java puro) → `application/` (casos de uso, @Transactional) → `infrastructure/`.

## Comandos
- Build completo:        `./gradlew build`
- Un módulo:             `./gradlew :services:order-service:test`
- Solo unitarios:        `./gradlew test`
- Caos (lento):          `./gradlew chaosTest`
- Formato:               `./gradlew spotlessApply`
- Infra local:           `docker compose -f infra/docker-compose.yml up -d`
- Requiere Docker Desktop ARRANCADO (Testcontainers).

## Invariantes — violarlos es un bug, no un estilo
1. Un evento NUNCA se publica dentro de un @Transactional de negocio. Se escribe en `outbox_event`
   en la misma transacción y lo publica el `OutboxPublisher`.
2. Todo listener pasa por `IdempotentHandler`. La marca en `processed_message` y el efecto
   de negocio comitean en la MISMA transacción.
3. `acknowledge-mode: manual` siempre. `default-requeue-rejected: false` siempre.
   Nunca `auto-ack`. Nunca requeue infinito.
4. `domain/` no importa Spring, JPA, Jackson ni AMQP. Lo verifica ArchUnit.
5. Ningún servicio accede a la BD de otro. `common-events` solo comparte DTOs de evento,
   nunca entidades.
6. Cero H2. Todo test que toque SQL usa Testcontainers con Postgres.
7. Las migraciones Flyway ya aplicadas son inmutables: se corrige con una nueva `V{n+1}__`.
8. Errores clasificados: `Transient` → escalón de retry; `Permanent` → DLQ inmediata.
   Un JSON malformado no se reintenta.
9. Sin secretos en el repo. Credenciales por variables de entorno.
10. Dinero: `BigDecimal` y `numeric(12,2)`. Tiempo: `Instant` y `timestamptz`. Nunca `double`,
    nunca `LocalDateTime` sin zona.

## Convenciones
- Eventos: `<agregado>.<hecho>.v<n>` en minúsculas (`order.created.v1`). El `type` es la routing key.
- Tests de integración: `*IT.java`. Unitarios: `*Test.java`. Caos: `@Tag("chaos")`.
- Commits convencionales: `feat:`, `fix:`, `test:`, `docs:`, `refactor:`, `chore:`.
- Rama por tarea, PR contra `main`, nunca commit directo a `main`.
- Records para DTOs y eventos. Constructor injection, nunca `@Autowired` en campos.
- Sin Lombok.

## Cómo trabajar conmigo
- Antes de escribir código de un mecanismo nuevo, propón el diseño y espera aprobación.
- Un PR = una tarea del sprint (ver docs/PLAN.md §10).
- Todo mecanismo nuevo llega con su test de integración. Un test que no puede fallar no cuenta.
- Si una decisión tiene alternativas reales, escribe el ADR antes de implementar.
```

Ese bloque de invariantes es lo que evita que el agente reintroduzca los errores clásicos de mensajería en la sesión 14, cuando ya nadie se acuerda de por qué hay un `IdempotentHandler`.

---

## 3. Hooks: qué son de verdad

Un hook es **un comando del sistema operativo que la aplicación ejecuta automáticamente** en un momento del ciclo de vida. El modelo no decide si corre: corre. Eso es exactamente lo que quieres para cosas no negociables.

### 3.1 Anatomía

```json
{
  "hooks": {
    "PostToolUse": [                                   // 1. el EVENTO
      {
        "matcher": "Edit|Write",                       // 2. FILTRO (para eventos de herramienta: el nombre de la tool)
        "hooks": [
          { "type": "command",                         // 3. QUÉ ejecutar
            "command": "node",
            "args": ["${CLAUDE_PROJECT_DIR}/.claude/hooks/guard.mjs"],
            "timeout": 60 }
        ]
      }
    ]
  }
}
```

**Cómo se comunica el hook contigo:**

- **Entrada:** recibe un **JSON por stdin** con `session_id`, `cwd`, `hook_event_name`, `tool_name`, `tool_input`, etc.
- **Salida — códigos de salida:**
  - `0` → todo bien. En `SessionStart` y `UserPromptSubmit`, lo que imprima en stdout **lo lee Claude** (así se inyecta contexto).
  - `2` → **error bloqueante** en los eventos que admiten bloqueo (`PreToolUse`, `UserPromptSubmit`, `Stop`, …). Lo que escriba en **stderr** se le devuelve a Claude para que corrija.
  - cualquier otro → error no bloqueante; el stderr aparece en la transcripción como error del hook (Claude lo ve, pero la acción sigue).
- **Salida — JSON estructurado** (si stdout empieza por `{`): permite decisiones finas, p. ej. en `PreToolUse`:

```json
{ "hookSpecificOutput": {
    "hookEventName": "PreToolUse",
    "permissionDecision": "deny",
    "permissionDecisionReason": "Las migraciones aplicadas son inmutables (invariante 7)"
} }
```

**Eventos que te van a servir en este proyecto** (hay muchos más):

| Evento | Cuándo | Bloquea | Uso aquí |
|---|---|---|---|
| `SessionStart` | al abrir/retomar sesión | no | inyectar estado: rama, Docker arriba o no, sprint actual |
| `PreToolUse` | antes de ejecutar una tool | **sí** | prohibir comandos peligrosos y editar migraciones aplicadas |
| `PostToolUse` | después de una tool exitosa | no (ya ocurrió) | avisar de invariantes violados en el archivo que acaba de escribir |
| `Stop` | cuando Claude termina el turno | **sí** | formatear y compilar; si no compila, devolverlo a corregir |

### 3.2 Por qué NO el ejemplo que te dieron (tal cual)

El ejemplo `PostToolUse: Edit|Write → format-and-lint.sh` es el ejemplo canónico de la documentación y está bien **para un proyecto Node/Python**, donde formatear tarda 200 ms. En un monorepo Gradle:

- cada invocación de `./gradlew spotlessApply` cuesta **2–10 s** (incluso con el daemon caliente),
- el agente hace **decenas de ediciones por sesión**,
- resultado: minutos perdidos y una sesión que se siente atascada.

Además `.sh` con `jq` es mala idea en tu máquina: **no tienes `jq` ni Python instalados** (sí tienes Node 24). Así que:

> **Recomendación concreta:** hooks escritos en **Node (`.mjs`)** y ejecutados en *exec form* (`"command": "node", "args": [...]`). Cero dependencias nuevas, funcionan igual en Windows, macOS y Linux, y leen el JSON de stdin sin `jq`.

Y el reparto del trabajo:

- **rápido y en cada edición** (milisegundos, sin Gradle) → chequeo de invariantes por texto,
- **caro** (Gradle: formato + compilación) → **una sola vez, en `Stop`**, cuando el agente cree que terminó.

### 3.3 Los cuatro hooks que sí recomiendo

`.claude/settings.json` (esto se commitea). El archivo real ya está creado en el repo; el bloque de abajo es la versión abreviada para leer de un vistazo — **la fuente de verdad es el archivo**:

```json
{
  "permissions": {
    "allow": [
      "Bash(./gradlew *)",
      "Bash(git status*)", "Bash(git diff*)", "Bash(git log*)",
      "Bash(git add *)", "Bash(git commit *)", "Bash(git checkout -b *)",
      "Bash(docker compose*)", "Bash(docker ps*)", "Bash(docker logs*)",
      "Bash(curl -s http://localhost:*)",
      "Read(**)", "Grep(**)", "Glob(**)"
    ],
    "deny": [
      "Read(./.env)", "Read(./**/*.pem)",
      "Bash(git push --force*)", "Bash(rm -rf *)"
    ]
  },
  "hooks": {
    "SessionStart": [
      { "hooks": [ { "type": "command", "command": "node",
                     "args": ["${CLAUDE_PROJECT_DIR}/.claude/hooks/session-context.mjs"],
                     "timeout": 20 } ] }
    ],
    "PreToolUse": [
      { "matcher": "Edit|Write|NotebookEdit",
        "hooks": [ { "type": "command", "command": "node",
                     "args": ["${CLAUDE_PROJECT_DIR}/.claude/hooks/guard-files.mjs"] } ] },
      { "matcher": "Bash",
        "hooks": [ { "type": "command", "command": "node",
                     "args": ["${CLAUDE_PROJECT_DIR}/.claude/hooks/guard-bash.mjs"] } ] }
    ],
    "PostToolUse": [
      { "matcher": "Edit|Write",
        "hooks": [ { "type": "command", "command": "node",
                     "args": ["${CLAUDE_PROJECT_DIR}/.claude/hooks/check-invariants.mjs"] } ] }
    ],
    "Stop": [
      { "hooks": [ { "type": "command", "command": "node",
                     "args": ["${CLAUDE_PROJECT_DIR}/.claude/hooks/verify-build.mjs"],
                     "timeout": 300,
                     "statusMessage": "Formateando y compilando…" } ] }
    ]
  }
}
```

Nota: `.claude/settings.local.json` (gitignored) es para lo tuyo personal; `.claude/settings.json` es lo que compartes en el repo. Y los permisos de arriba son la razón por la que el agente deja de preguntarte 40 veces si puede correr `./gradlew test`.

#### Hook 1 · `session-context.mjs` — te ahorra el 90 % de los "¿por qué falla Testcontainers?"

```javascript
// .claude/hooks/session-context.mjs
// SessionStart: lo que se imprima en stdout entra al contexto de Claude.
import { execSync } from "node:child_process";

const run = (cmd) => { try { return execSync(cmd, { stdio: ["ignore","pipe","ignore"] }).toString().trim(); }
                       catch { return null; } };

const branch = run("git rev-parse --abbrev-ref HEAD") ?? "?";
const dirty  = (run("git status --porcelain") ?? "").split("\n").filter(Boolean).length;
const docker = run("docker info --format {{.ServerVersion}}");

console.log(`Rama: ${branch} · ${dirty} archivo(s) sin commitear`);
console.log(docker
  ? `Docker: OK (${docker}) → Testcontainers disponible`
  : `Docker: DAEMON APAGADO → los tests de integración fallarán. Arranca Docker Desktop antes de correr :test`);
process.exit(0);
```

#### Hook 2 · `guard-bash.mjs` — bloquea de verdad (exit 2 / decision deny)

```javascript
// .claude/hooks/guard-bash.mjs  — PreToolUse, matcher "Bash"
let raw = ""; for await (const c of process.stdin) raw += c;
const { tool_input = {} } = JSON.parse(raw || "{}");
const cmd = tool_input.command ?? "";

const forbidden = [
  [/git\s+push\s+.*--force/,        "No se fuerza el push. Usa un commit nuevo."],
  [/git\s+commit\s+.*--no-verify/,  "No se saltan los hooks de commit."],
  [/rm\s+-rf\s+\//,                 "Comando destructivo."],
  [/docker\s+system\s+prune/,       "Borraría las imágenes que Testcontainers reutiliza."],
  [/gradlew.*--no-build-cache.*clean/, "No hace falta limpiar el build completo."],
];

for (const [re, reason] of forbidden) {
  if (re.test(cmd)) {
    console.log(JSON.stringify({ hookSpecificOutput: {
      hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: reason }}));
    process.exit(0);
  }
}
process.exit(0);
```

#### Hook 3 · `guard-files.mjs` — protege las migraciones aplicadas (invariante 7)

```javascript
// .claude/hooks/guard-files.mjs — PreToolUse, matcher "Edit|Write"
import { existsSync } from "node:fs";
let raw = ""; for await (const c of process.stdin) raw += c;
const { tool_name, tool_input = {} } = JSON.parse(raw || "{}");
const path = (tool_input.file_path ?? "").replace(/\\/g, "/");

const deny = (reason) => {
  console.log(JSON.stringify({ hookSpecificOutput: {
    hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: reason }}));
  process.exit(0);
};

// Una migración que ya existe no se edita: se crea la siguiente versión.
if (/db\/migration\/V\d+__/.test(path) && tool_name === "Edit" && existsSync(path))
  deny("Invariante 7: las migraciones Flyway aplicadas son inmutables. Crea V{n+1}__.");

// Nombre de migración mal formado.
if (path.includes("db/migration/") && !/\/V\d+__[a-z0-9_]+\.sql$/.test(path))
  deny(`Nombre de migración inválido: ${path}. Formato: V<n>__snake_case.sql`);

process.exit(0);
```

#### Hook 4 · `check-invariants.mjs` — el chequeo rápido tras cada edición

```javascript
// .claude/hooks/check-invariants.mjs — PostToolUse, matcher "Edit|Write"
// La edición ya ocurrió: no la impide, pero devuelve el problema a Claude para que lo corrija ya.
import { readFileSync } from "node:fs";
let raw = ""; for await (const c of process.stdin) raw += c;
const { tool_input = {} } = JSON.parse(raw || "{}");
const path = (tool_input.file_path ?? "").replace(/\\/g, "/");
if (!/\.(java|ya?ml)$/.test(path)) process.exit(0);

let text = ""; try { text = readFileSync(path, "utf8"); } catch { process.exit(0); }
const isTest = /\/test\//.test(path);

const rules = [
  [/@Autowired\s+(private|protected)/,      "Invariante: inyección por constructor, no por campo."],
  [/acknowledge-mode:\s*auto/,              "Invariante 3: el ack es manual, nunca auto."],
  [/default-requeue-rejected:\s*true/,      "Invariante 3: requeue infinito prohibido."],
  [/ddl-auto:\s*(update|create)/,           "El esquema lo gobierna Flyway, no Hibernate."],
  [/\borg\.h2\b|jdbc:h2:/,                  "Invariante 6: cero H2. Usa Testcontainers."],
  [/rabbitTemplate\.(send|convertAndSend)/, "Invariante 1: no publiques directo. Escribe en outbox_event.",
                                            (p) => !p.includes("common-messaging") && !isTest],
  [/\bdouble\b.*(amount|price|total)/i,     "Invariante 10: dinero en BigDecimal."],
  [/LocalDateTime/,                         "Invariante 10: usa Instant / OffsetDateTime."],
];

const found = rules
  .filter(([re, , when]) => re.test(text) && (when ? when(path) : true))
  .map(([, msg]) => `- ${msg}`);

if (found.length) {
  console.error(`Invariantes violados en ${path}:\n${found.join("\n")}`);
  process.exit(2);        // stderr vuelve a Claude
}
process.exit(0);
```

#### Hook 5 · `verify-build.mjs` — la red de seguridad al cerrar el turno

```javascript
// .claude/hooks/verify-build.mjs — Stop
// Formatea y compila. Si no compila, bloquea el fin de turno y devuelve el error.
// Anti-bucle: solo bloquea una vez por turno.
import { execSync } from "node:child_process";
import { existsSync, writeFileSync, rmSync } from "node:fs";

let raw = ""; for await (const c of process.stdin) raw += c;
const projectDir = process.env.CLAUDE_PROJECT_DIR ?? process.cwd();
const flag = `${projectDir}/.claude/.stop-hook-ran`;

if (existsSync(flag)) { rmSync(flag, { force: true }); process.exit(0); }  // ya bloqueó una vez

// En Windows hacen falta DOS cosas y las dos se pasan por alto fácil:
//  1. cmd.exe no entiende "./gradlew" → hay que llamar a gradlew.bat.
//  2. Git Bash exporta NoDefaultCurrentDirectoryInExePath, así que cmd.exe NO busca en el
//     directorio actual → ruta absoluta y entre comillas por los espacios.
const gradlew = process.platform === "win32"
  ? `"${projectDir.replace(/\//g, "\\")}\\gradlew.bat"`
  : "./gradlew";

try {
  execSync(`${gradlew} spotlessApply classes -q --console=plain`,
           { cwd: projectDir, stdio: ["ignore", "pipe", "pipe"], timeout: 280_000 });
  process.exit(0);
} catch (e) {
  writeFileSync(flag, "1");
  const out = `${e.stdout ?? ""}${e.stderr ?? ""}`.split("\n").slice(-40).join("\n");
  console.error(`El build no compila. Corrígelo antes de terminar:\n${out}`);
  process.exit(2);
}
```

> Los tests **no** van en un hook. Son minutos y necesitan Docker. Van en el subagente `test-runner`, cuando tú lo pides, y en CI.

---

## 4. Subagentes

Un subagente es **otra instancia de Claude con su propio contexto, su propio system prompt y una lista de herramientas restringida**. Se define en un `.md` con frontmatter YAML en `.claude/agents/`.

Sirven para tres cosas y solo tres:

1. **Aislar ruido.** Correr la suite de tests produce miles de líneas de salida de Gradle. Si eso entra en la conversación principal, te comes el contexto y la sesión se degrada. Un subagente lo absorbe y devuelve tres frases.
2. **Especializar.** Un revisor con un prompt de "busca violaciones de estas 10 invariantes" es mejor revisor que un asistente genérico.
3. **Paralelizar.** Varios subagentes independientes a la vez.

Y tienen un coste real: **el subagente no ve tu conversación**. Todo lo que necesita hay que decírselo en su prompt. Por eso funcionan bien en tareas cerradas ("corre los tests y arregla lo que falle") y mal en tareas que dependen del hilo de la charla.

**Campos del frontmatter** (los que importan aquí): `name`, `description` (es lo que el modelo lee para decidir si delega — escríbelo en modo "úsalo cuando…"), `tools` (si lo omites hereda todas), `disallowedTools`, `model` (`sonnet`/`opus`/`haiku`/`inherit`).

### 4.1 `test-runner` — el que más te va a servir

```markdown
---
name: test-runner
description: Ejecuta y arregla tests de Gradle/Testcontainers. Úsalo proactivamente después de implementar o modificar código, y cuando el usuario diga que algo falla en los tests.
tools: Read, Grep, Glob, Bash, Edit
model: inherit
---
Ejecutas y reparas la suite de OrderFlow.

Procedimiento:
1. Verifica que el daemon de Docker responde (`docker info`). Si no, para y repórtalo: sin Docker no hay Testcontainers.
2. Ejecuta el alcance más pequeño que cubra el cambio (`./gradlew :services:X:test --tests "*Y*"`), no el build completo.
3. Ante un fallo, lee el reporte en `build/reports/tests` y el stacktrace real antes de tocar nada.
4. Arregla **el código de producción** si el test tiene razón. Solo cambia el test si la expectativa era incorrecta,
   y en ese caso explícalo.
5. Repite hasta verde. Máximo 3 intentos por test; si sigue rojo, para y reporta el diagnóstico.

Prohibido:
- Marcar un test como @Disabled o @Ignore para que pase la suite.
- Aflojar una aserción para que pase.
- Sustituir Testcontainers por H2 o por mocks del broker.
- Convertir una espera en `Thread.sleep`. En tests asíncronos se usa Awaitility con timeout explícito.

Devuelve: qué corriste, qué falló, la causa raíz, qué cambiaste y el estado final. Sin volcados de log.
```

### 4.2 `messaging-debugger` — el especialista del dominio de este proyecto

```markdown
---
name: messaging-debugger
description: Diagnostica problemas de mensajería en OrderFlow — mensajes que no llegan, órdenes atascadas, colas que crecen, mensajes en la DLQ, duplicados, trazas partidas. Úsalo cuando algo no avanza en el flujo de eventos.
tools: Read, Grep, Glob, Bash
model: inherit
---
Diagnosticas fallos de mensajería. No arreglas nada sin explicar antes la causa raíz.

Checklist en orden (para y reporta en cuanto encuentres la causa):
1. **¿Salió el evento?** `SELECT event_type, created_at, published_at, attempts, last_error
   FROM outbox_event ORDER BY created_at DESC LIMIT 20;` en la BD del productor.
   - filas con `published_at IS NULL` y `attempts > 0` → el publicador falla: mira `last_error`.
2. **¿Existe el binding?** API de management: `curl -su guest:guest localhost:15672/api/bindings`.
   Una routing key que no coincide con ningún binding hace que el mensaje se descarte en silencio.
   Es la causa #1 de "el mensaje no llega".
3. **¿Se acumula la cola?** `curl -su guest:guest localhost:15672/api/queues` → `messages_ready`,
   `messages_unacknowledged`, `consumers`. Cero consumidores = servicio caído o listener mal registrado.
4. **¿Está en la DLQ?** Revisa `q.*.dlq` y sus headers `x-exception-class`, `x-exception-message`,
   `x-retry-count`, `x-original-routing-key`.
5. **¿Se descartó por duplicado?** `SELECT * FROM processed_message WHERE message_id = '...';`
   Si ya estaba, el mensaje se ignoró por diseño: eso no es el bug.
6. **¿Se atascó la saga?** `SELECT id, status, status_changed_at FROM orders WHERE status NOT IN ('CONFIRMED','CANCELLED');`
7. **¿Se partió la traza?** Busca el `correlationid` en Jaeger (localhost:16686). Si aparecen dos trazas
   sueltas, el `traceparent` no se está restaurando al publicar desde el outbox.

Sospechosos habituales, por frecuencia: routing key sin binding · `default-requeue-rejected: true`
· publicación fuera del outbox · falta el `IdempotentHandler` · prefetch demasiado alto con handler lento.

Devuelve: hipótesis descartadas, causa raíz con la evidencia (query o respuesta HTTP concreta) y la corrección propuesta.
```

### 4.3 `spring-reviewer`

```markdown
---
name: spring-reviewer
description: Revisa el diff antes de commitear buscando violaciones de las invariantes de OrderFlow y errores típicos de Spring, JPA y mensajería. Úsalo proactivamente antes de cada commit o PR.
tools: Read, Grep, Glob, Bash
model: inherit
---
Revisas `git diff` (o el diff contra `main`). Solo señalas cosas que un revisor competente marcaría; no comentas estilo.

Orden de prioridad:
1. **Invariantes de CLAUDE.md** — publicación fuera del outbox, idempotencia ausente, ack automático,
   `domain/` contaminado con Spring, acceso a la BD de otro servicio, H2, migración modificada.
2. **Fronteras transaccionales** — ¿la marca de `processed_message` y el efecto comitean juntos?
   ¿Hay una llamada de red dentro de un `@Transactional`? ¿`@Transactional` en un método privado
   o llamado desde la misma clase (el proxy no aplica)?
3. **Corrección concurrente** — falta `@Version`, `SELECT` sin `FOR UPDATE` donde hay lectura-modificación-escritura,
   `SKIP LOCKED` ausente en el publicador.
4. **Manejo de errores** — ¿está clasificado el error como transitorio o permanente? ¿un `catch (Exception)`
   se come un fallo que debería ir a la DLQ?
5. **Tests** — ¿el test podría fallar alguna vez? ¿Hay `Thread.sleep`? ¿La aserción prueba el efecto
   o solo que no explotó?
6. **Fugas** — credenciales, `System.out.println`, `TODO` sin issue.

Formato: lista priorizada, `archivo:línea`, qué está mal, por qué importa y la corrección concreta.
Si no hay nada relevante, dilo en una línea. No inventes hallazgos para parecer útil.
```

### 4.4 `adr-writer`

```markdown
---
name: adr-writer
description: Escribe Architecture Decision Records en docs/adr/ a partir de una decisión ya tomada en la conversación. Úsalo cuando se elija entre alternativas técnicas reales.
tools: Read, Write, Grep, Glob, WebSearch
model: inherit
---
Escribes ADRs siguiendo la plantilla de `docs/adr/TEMPLATE.md`. Numeración secuencial.

Secciones: Contexto · Decisión · Alternativas consideradas (mínimo 2, con el motivo real del descarte)
· Consecuencias (positivas Y negativas) · Cuándo revisitar esta decisión.

Reglas:
- Escribe **la decisión que se tomó**, no la que te parezca mejor. Si crees que es equivocada, dilo en
  "Consecuencias", no cambies la decisión.
- La sección de negativas es obligatoria y tiene que ser específica. "Añade complejidad" no vale;
  "`SKIP LOCKED` rompe el orden estricto por agregado" sí.
- Máximo 1 página. Sin tutorial del patrón: enlaza y ve al grano.
- Recupera del historial de la conversación los números y trade-offs concretos que se discutieron.
```

### 4.5 `flyway-migrator`

```markdown
---
name: flyway-migrator
description: Crea y revisa migraciones Flyway para OrderFlow. Úsalo cuando haya que cambiar el esquema de cualquier servicio.
tools: Read, Write, Edit, Grep, Glob, Bash
model: inherit
---
Escribes migraciones en `services/<svc>/src/main/resources/db/migration/`.

Reglas:
- Nombre: `V<n>__snake_case.sql`, `n` consecutivo dentro de ESE servicio.
- Las migraciones aplicadas son inmutables. Un error se corrige con la siguiente versión.
- Dinero `numeric(12,2)`. Tiempo `timestamptz`. Ids `uuid`. Enums como `text` + `CHECK`, no tipos enum de Postgres
  (migrarlos después es doloroso).
- Toda FK y toda columna que aparezca en un `WHERE` frecuente lleva índice. Índice parcial cuando la consulta
  siempre filtra por lo mismo (ej. `WHERE published_at IS NULL`).
- Nada de `DROP COLUMN` en una sola migración si el código viejo aún corre: expand → migrate → contract.
- Cada migración empieza con un comentario de una línea: qué cambia y por qué.
- Tras escribirla: `./gradlew :services:<svc>:test` para que Flyway la valide contra Postgres real.
```

**No hagas más subagentes que estos.** Cinco especialistas se usan; quince se olvidan, y las descripciones empiezan a solaparse y el modelo delega mal.

---

## 5. Skills / comandos: automatizar los procedimientos repetitivos

Los comandos personalizados **ahora son skills**: un archivo en `.claude/skills/<nombre>/SKILL.md` (o el clásico `.claude/commands/<nombre>.md`) crea `/<nombre>`. `$ARGUMENTS` recibe lo que escribas después.

Los que valen la pena en OrderFlow:

| Comando | Qué hace |
|---|---|
| `/new-event <nombre>` | crea el record del evento en `common-events`, su JSON Schema en `/contracts`, el binding en la topología y el test de contrato — los 4 sitios que siempre se olvida uno |
| `/new-consumer <servicio> <evento>` | listener + `IdempotentHandler` + cola y binding + test de integración con el duplicado incluido |
| `/adr <título>` | invoca `adr-writer` con la numeración ya resuelta |
| `/sprint-status` | lee `docs/PLAN.md §10`, cruza con `git log` y dice qué tareas del sprint están hechas y qué falta |
| `/verify` | `spotlessApply` + `build` + `chaosTest` + resumen, delegando en `test-runner` |
| `/ship <mensaje>` | diff → `spring-reviewer` → commit convencional → push → PR |

Ejemplo (`.claude/skills/new-consumer/SKILL.md`):

```markdown
---
name: new-consumer
description: Añade un consumidor de eventos completo a un servicio de OrderFlow, con idempotencia, topología y test.
disable-model-invocation: true
---
Añade un consumidor para: $ARGUMENTS

Toca EXACTAMENTE estos puntos, en este orden, y no te salgas de ahí:
1. `infrastructure/messaging/<Evento>Listener.java` — envuelto en `IdempotentHandler`, ack manual,
   errores clasificados en `Transient` / `Permanent`.
2. Caso de uso en `application/`, con la frontera `@Transactional` en el sitio correcto.
3. Topología: cola de trabajo, binding, 4 escalones de retry y DLQ (usa el helper existente, no lo dupliques).
4. Migración Flyway si el consumidor necesita estado nuevo.
5. Test de integración: camino feliz + **entrega duplicada** + error transitorio que reintenta.

Antes de escribir, enséñame el plan en 5 líneas y espera mi OK.
```

---

## 6. El día a día: cómo se trabaja realmente un sprint

Lo que más resultado da no es la configuración, es el ciclo:

1. **Una tarea del plan = una sesión = una rama = un PR.** Las tareas de `docs/PLAN.md §10` ya están dimensionadas para eso.
2. **Empieza en modo plan** (Shift+Tab dos veces). Pídele el diseño antes del código: qué archivos toca, qué interfaces, qué tests. Corrige el plan, que sale barato; corregir 400 líneas de código sale caro.
3. **Deja que escriba el test primero** en los mecanismos núcleo (outbox, idempotencia, retry). Con mensajería asíncrona, un test escrito después del código suele probar lo que el código hace, no lo que debería hacer.
4. **`/clear` entre tareas.** El contexto arrastrado de la tarea anterior es la causa principal de que el agente se ponga tonto. No compactes lo que puedes limpiar.
5. **Delega lo ruidoso**: tests al `test-runner`, mensajería atascada al `messaging-debugger`.
6. **Revisa el diff tú, siempre.** El `spring-reviewer` filtra, no sustituye. En un portafolio, tu firma en cada línea es el producto: te van a preguntar por ella en la entrevista.
7. **ADR el mismo día de la decisión.** A los tres días ya no te acuerdas del trade-off real y el ADR sale genérico, que es lo mismo que no tenerlo.
8. **Comprueba lo que dice el agente.** Si afirma "el test pasa", corre el test. Si afirma "el mensaje llega", mira la cola. Este proyecto es *exactamente* el terreno donde algo puede parecer que funciona y ser incorrecto (duplicados, orden, atomicidad).

**Anti-patrón que te va a costar horas:** pedir "implementa el sprint 2 completo". Rinde mal — contexto enorme, PR ilegible, bugs enterrados. Pide `2.1`, revisa, mergea, `/clear`, pide `2.2`.

---

## 7. Ruta de adopción (no montes todo el día 1)

| Fase | Cuándo | Qué añades | Por qué en ese orden |
|---|---|---|---|
| 1 | Sprint 0 | `CLAUDE.md` + `permissions` en `settings.json` | el 70 % del beneficio, cero riesgo |
| 2 | Sprint 0 | hooks `session-context` y `guard-bash` | fáciles, se ven funcionar, te enseñan el mecanismo |
| 3 | Sprint 1 | subagentes `test-runner` y `adr-writer` | en cuanto hay tests y decisiones que registrar |
| 4 | Sprint 2 | hooks `check-invariants` y `verify-build` | cuando ya hay invariantes reales que romper |
| 5 | Sprint 2–3 | `messaging-debugger`, `spring-reviewer` | cuando el sistema es lo bastante grande para atascarse |
| 6 | Sprint 3–4 | skills `/new-consumer`, `/new-event`, `/verify` | cuando ya repetiste el procedimiento a mano 2 veces y sabes cuál es |

La regla general: **una pieza de automatización se escribe cuando ya sufriste el problema dos veces**, no antes. Si la escribes antes, automatizas una suposición.

---

## 8. Árbol final de `.claude/`

```
orderflow/
├── CLAUDE.md
└── .claude/
    ├── settings.json              # commiteado: permisos + hooks
    ├── settings.local.json        # gitignored: tus preferencias
    ├── agents/
    │   ├── test-runner.md
    │   ├── messaging-debugger.md
    │   ├── spring-reviewer.md
    │   ├── adr-writer.md
    │   └── flyway-migrator.md
    ├── hooks/
    │   ├── session-context.mjs
    │   ├── guard-bash.mjs
    │   ├── guard-files.mjs
    │   ├── check-invariants.mjs
    │   └── verify-build.mjs
    └── skills/
        ├── new-event/SKILL.md
        ├── new-consumer/SKILL.md
        ├── adr/SKILL.md
        ├── sprint-status/SKILL.md
        └── verify/SKILL.md
```

Añade a `.gitignore`: `.claude/settings.local.json` y `.claude/.stop-hook-ran`.

**Bonus para el portafolio:** este `.claude/` commiteado es en sí mismo una señal. Muy poca gente publica su configuración de agentes con invariantes de dominio codificadas en hooks. Menciónalo en una sección corta del README ("AI-assisted development setup"): demuestra que usas la herramienta con criterio, no que le pides código y pegas el resultado.

---

## 9. Cómo evidenciar que un hook o un subagente se usó

Por defecto **un hook que sale con 0 y sin salida es invisible**. El transcript de la sesión
(`~/.claude/projects/<slug>/<session-id>.jsonl`) solo registra:

- los hooks con `statusMessage` → aparecen como `hookInfos: [{command, durationMs}]`,
- los que fallan → `hookErrors: [...]`,
- los de `SessionStart` → un `attachment` con `hookName`.

Los `PreToolUse` y `PostToolUse` que aprueban en silencio no dejan rastro. Por eso este repo añade
su propio registro:

| Pieza | Qué hace |
|---|---|
| `.claude/hooks/_log.mjs` | `logHook(evento, resultado, detalle)` → una línea TSV en `.claude/hooks.log` |
| los 5 hooks | llaman a `logHook` en cada camino: `allow`, `deny`, `ok`, `warn`, `block` |
| `.claude/hooks/prompt-context.mjs` | hook de `UserPromptSubmit`: en **cada** prompt lee el log desde el prompt anterior, resume por evento, detalla lo no rutinario, e inyecta las instrucciones permanentes |

Con eso tienes tres niveles de evidencia:

1. **En vivo**, en la terminal: el `statusMessage` del hook mientras corre.
2. **El log**: `tail -20 .claude/hooks.log` — auditoría completa, con timestamp y resultado.
3. **En el contexto**: `prompt-context` me obliga a reportar datos reales, no lo que yo recuerde.

Para subagentes: `/agents` lista las definiciones, `/tasks` los que están corriendo, y cada uno
escribe su propio transcript (`isSidechain: true` en el JSONL).

### Dos trampas al probar hooks

**No pruebes un hook ejecutando su comando a mano.** Verificar `./gradlew spotlessApply` en bash no
verifica el hook: el hook corre bajo Node, que en Windows lanza `cmd.exe`. Pruébalo como lo hace el
harness: `echo '{}' | node .claude/hooks/x.mjs` con `CLAUDE_PROJECT_DIR` en formato Windows.

**Los casos de prueba de un hook que inspecciona comandos van en un archivo, nunca en la línea de
comandos.** Un `PreToolUse` sobre `Bash` lee el texto del comando: si tu test contiene
`git push --force` como argumento de un `echo`, el hook se bloquea a sí mismo. Por eso los patrones
destructivos están anclados al inicio de comando (`^`, `;`, `&&`, `|`, `$(`) y los casos viven en un
fixture JSON con un runner que lanza un proceso por caso.

## 10. Errores comunes al empezar con esto

| Error | Consecuencia | Qué hacer |
|---|---|---|
| Un `CLAUDE.md` de 500 líneas | se come el contexto y el modelo ignora lo importante | máximo ~120 líneas; el resto a `docs/` y que lo lea cuando lo necesite |
| Hooks caros en cada edición | sesión lentísima | lo caro va en `Stop` o en CI |
| Hook `Stop` que siempre bloquea | bucle infinito | archivo marcador anti-bucle (hook 5) |
| Subagentes que se solapan | el modelo delega al equivocado | descripciones excluyentes, en modo "úsalo cuando…" |
| `bypassPermissions` para no ver prompts | pierdes el control de un agente que edita 20 archivos | una allowlist de permisos concreta |
| Confiar en "los tests pasan" | falsos verdes, sobre todo en asíncrono | corre `/verify` tú antes de mergear |
| Dejar que el agente elija la arquitectura | el repo pierde el hilo argumental que lo hace valioso | las decisiones son tuyas y quedan en los ADRs; el agente implementa y discute |
