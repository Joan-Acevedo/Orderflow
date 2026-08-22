// UserPromptSubmit — se ejecuta en CADA prompt tuyo, antes de que Claude responda.
// Su stdout entra al contexto, así que sirve para dos cosas:
//   1. Contarle qué hooks corrieron desde tu prompt anterior, con datos reales del log.
//   2. Recordarle instrucciones permanentes que deben valer SIEMPRE, sin depender de que
//      CLAUDE.md se haya recargado.
import { readFileSync, writeFileSync, existsSync } from "node:fs";

const dir = process.env.CLAUDE_PROJECT_DIR ?? process.cwd();
const logPath = `${dir}/.claude/hooks.log`;
const markPath = `${dir}/.claude/.last-prompt`;

const since = existsSync(markPath) ? readFileSync(markPath, "utf8").trim() : "";
const lines = existsSync(logPath)
    ? readFileSync(logPath, "utf8").split("\n").filter(Boolean)
    : [];

const nuevas = lines.filter((l) => l.split("\t")[0] > since);

// Cuenta por evento y separa lo que NO fue rutinario (bloqueos, avisos, errores)
const conteo = new Map();
const relevantes = [];
for (const l of nuevas) {
    const [ts, event, result, detail] = l.split("\t");
    conteo.set(event, (conteo.get(event) ?? 0) + 1);
    if (result !== "ok" && result !== "allow") {
        relevantes.push(`  ${result.toUpperCase()} ${event}: ${detail}`);
    }
}

const partes = [];

if (nuevas.length > 0) {
    const resumen = [...conteo.entries()].map(([e, n]) => `${e}×${n}`).join(", ");
    partes.push(`Hooks ejecutados desde el prompt anterior: ${resumen}`);
    if (relevantes.length > 0) {
        partes.push("No rutinarios:");
        partes.push(...relevantes.slice(-15));
    }
} else {
    partes.push("Hooks ejecutados desde el prompt anterior: ninguno.");
}

// Instrucciones permanentes. Esto se inyecta en cada turno, así que no depende
// de que CLAUDE.md se haya recargado tras una edición.
partes.push(
    "Instrucción permanente: al cerrar tu respuesta, añade un resumen de una o dos líneas " +
        "de los subagentes, hooks y skills que se usaron en este turno. Usa los datos de arriba, " +
        "no tu memoria. Si no se usó ninguno, dilo."
);

console.log(partes.join("\n"));

// Marca el corte para el próximo prompt
try {
    writeFileSync(markPath, new Date().toISOString());
} catch {
    // si no se puede escribir, el próximo turno repetirá algunas líneas: no es grave
}
process.exit(0);
