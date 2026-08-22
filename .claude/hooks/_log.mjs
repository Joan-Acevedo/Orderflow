// Registro compartido por todos los hooks.
// Un hook que sale con 0 y sin salida es invisible en el transcript: esto le da rastro.
// Formato TSV para poder leerlo con grep/cut sin dependencias.
import { appendFileSync } from "node:fs";

const LOG_PATH = () => `${process.env.CLAUDE_PROJECT_DIR ?? process.cwd()}/.claude/hooks.log`;

/**
 * @param {string} event   evento + matcher, p.ej. "PreToolUse/Bash"
 * @param {string} result  "ok" | "allow" | "deny" | "block" | "warn"
 * @param {string} detail  una línea, sin saltos
 */
export function logHook(event, result, detail = "") {
    const line = [new Date().toISOString(), event, result, detail.replace(/\s+/g, " ").slice(0, 300)].join("\t");
    try {
        appendFileSync(LOG_PATH(), line + "\n");
    } catch {
        // el log nunca debe romper un hook
    }
}
