// Stop — formatea y compila al cerrar el turno. Si no compila, bloquea (exit 2) y devuelve el error.
// Los tests NO van aquí: son minutos y necesitan Docker. Van en el subagente test-runner y en CI.
// Anti-bucle: solo bloquea una vez seguida; a la siguiente deja pasar.
import { execSync } from "node:child_process";
import { existsSync, writeFileSync, rmSync } from "node:fs";
import { logHook } from "./_log.mjs";

let raw = "";
for await (const chunk of process.stdin) raw += chunk;

const projectDir = process.env.CLAUDE_PROJECT_DIR ?? process.cwd();
const flagFile = `${projectDir}/.claude/.stop-hook-ran`;

// execSync usa el shell del sistema: cmd.exe en Windows, sh en Linux/macOS.
// En Windows hacen falta DOS cosas, y las dos son fáciles de pasar por alto:
//   1. cmd.exe no entiende la sintaxis "./gradlew" → hay que llamar a gradlew.bat.
//   2. Git Bash exporta NoDefaultCurrentDirectoryInExePath, que hace que cmd.exe NO busque
//      ejecutables en el directorio actual. Por eso "gradlew.bat" a secas tampoco se resuelve
//      aunque el `cwd` sea el correcto: hay que dar la ruta absoluta, entre comillas por los espacios.
const isWindows = process.platform === "win32";
const gradlew = isWindows
    ? `"${projectDir.replace(/\//g, "\\")}\\gradlew.bat"`
    : "./gradlew";

// El proyecto Gradle todavía no existe (Sprint 0): nada que verificar.
if (!existsSync(`${projectDir}/gradlew`)) process.exit(0);

// Si ya bloqueamos en el turno anterior, no volvemos a bloquear.
if (existsSync(flagFile)) {
  rmSync(flagFile, { force: true });
  process.exit(0);
}

try {
  execSync(`${gradlew} spotlessApply classes -q --console=plain`, {
    cwd: projectDir,
    stdio: ["ignore", "pipe", "pipe"],
    timeout: 280_000,
  });
  logHook("Stop/verify-build", "ok", "spotlessApply + classes");
  process.exit(0);
} catch (error) {
  writeFileSync(flagFile, "1");
  const output = `${error.stdout ?? ""}${error.stderr ?? ""}`
    .split("\n")
    .filter(Boolean)
    .slice(-40)
    .join("\n");
  console.error(`El proyecto no compila o el formato falló. Corrígelo antes de terminar:\n${output}`);
  logHook("Stop/verify-build", "block", output.split("\n").slice(0, 3).join(" | "));
  process.exit(2);
}
