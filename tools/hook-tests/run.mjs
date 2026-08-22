// Pruebas de los hooks de Claude Code.
//
//   node tools/hook-tests/run.mjs
//
// Por qué existe este runner y no un script de shell: un hook de PreToolUse sobre Bash
// inspecciona el TEXTO del comando, así que si los casos de prueba viajan en la línea de
// comandos, el hook se bloquea a sí mismo. Los casos viven en un JSON y aquí se lanza
// un proceso por caso, igual que hace el harness.
import { readFileSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const aqui = dirname(fileURLToPath(import.meta.url));
const raiz = join(aqui, "..", "..");

const suites = [
    {
        nombre: "guard-bash",
        hook: join(raiz, ".claude", "hooks", "guard-bash.mjs"),
        casos: JSON.parse(readFileSync(join(aqui, "guard-bash.cases.json"), "utf8")),
        entrada: (cmd) => ({ tool_name: "Bash", tool_input: { command: cmd } }),
    },
];

let fallos = 0;
let total = 0;

for (const suite of suites) {
    console.log(`\n${suite.nombre}`);
    for (const { esperado, cmd, nota } of suite.casos) {
        total++;
        const res = spawnSync(process.execPath, [suite.hook], {
            input: JSON.stringify(suite.entrada(cmd)),
            encoding: "utf8",
            env: { ...process.env, CLAUDE_PROJECT_DIR: raiz },
        });
        const real = (res.stdout ?? "").includes('"deny"') ? "bloquear" : "permitir";
        const ok = real === esperado;
        if (!ok) fallos++;
        console.log(`  ${ok ? "OK   " : "FALLA"} ${esperado.padEnd(9)} ${cmd}${nota ? `   (${nota})` : ""}`);
    }
}

console.log(fallos === 0 ? `\n${total}/${total} correctos` : `\n${fallos} de ${total} fallan`);
process.exit(fallos === 0 ? 0 : 1);
