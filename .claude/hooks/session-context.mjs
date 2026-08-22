// SessionStart — inyecta estado del proyecto en el contexto.
// En este evento, lo que se imprime en stdout lo lee Claude.
import { execSync } from "node:child_process";
import { existsSync } from "node:fs";
import { logHook } from "./_log.mjs";

const projectDir = process.env.CLAUDE_PROJECT_DIR ?? process.cwd();

const run = (cmd) => {
  try {
    return execSync(cmd, { cwd: projectDir, stdio: ["ignore", "pipe", "ignore"] }).toString().trim();
  } catch {
    return null;
  }
};

const branch = run("git rev-parse --abbrev-ref HEAD") ?? "?";
const dirty = (run("git status --porcelain") ?? "").split("\n").filter(Boolean).length;
const lastCommit = run("git log -1 --format=%s") ?? "-";
const dockerVersion = run("docker info --format {{.ServerVersion}}");

const lines = [
  `Rama: ${branch} · ${dirty} archivo(s) sin commitear · último commit: ${lastCommit}`,
  dockerVersion
    ? `Docker: OK (${dockerVersion}) → Testcontainers disponible.`
    : `Docker: DAEMON APAGADO. Los tests de integración con Testcontainers fallarán; ` +
      `avisa al usuario de arrancar Docker Desktop antes de correr :test.`,
];

if (!existsSync(`${projectDir}/gradlew`)) {
  lines.push(
    "El proyecto Gradle todavía no existe (falta ./gradlew). Estamos en la fase de Sprint 0 " +
      "del plan en docs/PLAN.md §10."
  );
}

console.log(lines.join("\n"));
logHook("SessionStart", "ok", `rama=${branch} sinCommitear=${dirty} docker=${dockerVersion ? "up" : "DOWN"}`);
process.exit(0);
