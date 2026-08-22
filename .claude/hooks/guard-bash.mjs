// PreToolUse (matcher: Bash) — bloquea comandos que no queremos en este repo.
// Devuelve una decisión de permiso en JSON por stdout.
import { logHook } from "./_log.mjs";

let raw = "";
for await (const chunk of process.stdin) raw += chunk;

let payload = {};
try {
  payload = JSON.parse(raw || "{}");
} catch {
  process.exit(0); // ante un input ilegible, no interferimos
}

const cmd = payload.tool_input?.command ?? "";

// Los patrones se anclan al INICIO de un comando: principio de línea, o después de
// ; && || | ( $( `. Sin esto, `echo "no hagas git push --force"` se bloquearía a sí mismo:
// un falso positivo real que apareció probando este hook.
const START = String.raw`(?:^|[\n;&|(]\s*|\$\(\s*|\`\s*)`;
const atStart = (body) => new RegExp(START + body);

const FORBIDDEN = [
  [atStart(String.raw`git\s+push\s+[^|;&]*--force`), "No se fuerza el push en este repo. Haz un commit nuevo encima."],
  [atStart(String.raw`git\s+commit\s+[^|;&]*--no-verify`), "No se saltan los hooks de commit."],
  // `main` con lookahead negativo para no bloquear ramas tipo feature/main-refactor
  [
    atStart(String.raw`git\s+push\b[^|;&]*\bmain(?![\w/-])`),
    "Nada se empuja directo a main: rama por tarea y PR. Lo replica el hook de git en tools/git-hooks/pre-push.",
  ],
  [atStart(String.raw`git\s+reset\s+--hard`), "Reset destructivo. Usa `git stash` o revierte con un commit."],
  [atStart(String.raw`rm\s+-rf\s+(?:/|~|\.\s*$)`), "Comando destructivo sobre una ruta demasiado amplia."],
  [
    atStart(String.raw`docker\s+system\s+prune`),
    "Borraría las imágenes que Testcontainers reutiliza. Limpia contenedores uno a uno.",
  ],
  // Este no se ancla a propósito: un jdbc:h2 en cualquier posición de la línea es un problema.
  [/jdbc:h2:|org\.h2\./, "Invariante 6: cero H2 en este proyecto. Los tests usan Testcontainers con Postgres."],
];

for (const [pattern, reason] of FORBIDDEN) {
  if (pattern.test(cmd)) {
    console.log(
      JSON.stringify({
        hookSpecificOutput: {
          hookEventName: "PreToolUse",
          permissionDecision: "deny",
          permissionDecisionReason: reason,
        },
      })
    );
    logHook("PreToolUse/Bash", "deny", `${reason} | ${cmd}`);
    process.exit(0);
  }
}

logHook("PreToolUse/Bash", "allow", cmd);
process.exit(0);
