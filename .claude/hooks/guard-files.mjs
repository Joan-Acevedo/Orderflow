// PreToolUse (matcher: Edit|Write) — protege las migraciones Flyway (invariante 7)
// y fuerza la convención de nombres.
import { existsSync } from "node:fs";
import { logHook } from "./_log.mjs";

let raw = "";
for await (const chunk of process.stdin) raw += chunk;

let payload = {};
try {
  payload = JSON.parse(raw || "{}");
} catch {
  process.exit(0);
}

const toolName = payload.tool_name ?? "";
const filePath = (payload.tool_input?.file_path ?? "").replace(/\\/g, "/");

const deny = (reason) => {
  console.log(
    JSON.stringify({
      hookSpecificOutput: {
        hookEventName: "PreToolUse",
        permissionDecision: "deny",
        permissionDecisionReason: reason,
      },
    })
  );
  logHook(`PreToolUse/${toolName}`, "deny", `${reason} | ${filePath}`);
  process.exit(0);
};

if (filePath.includes("/db/migration/")) {
  // Una migración que ya existe no se edita: se crea la siguiente versión.
  if (toolName === "Edit" && existsSync(filePath)) {
    deny(
      "Invariante 7: las migraciones Flyway ya aplicadas son inmutables. " +
        "Crea una nueva V{n+1}__descripcion.sql con la corrección."
    );
  }
  // Convención de nombres de Flyway.
  if (!/\/V\d+__[a-z0-9_]+\.sql$/.test(filePath)) {
    deny(`Nombre de migración inválido: ${filePath}. Formato esperado: V<n>__snake_case.sql`);
  }
}

// No escribir dentro de directorios generados.
if (/\/(build|\.gradle|target)\//.test(filePath)) {
  deny(`${filePath} está en un directorio generado por el build; no se edita a mano.`);
}

logHook(`PreToolUse/${toolName}`, "allow", filePath);
process.exit(0);
