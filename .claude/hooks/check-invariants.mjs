// PostToolUse (matcher: Edit|Write) — chequeo rápido de invariantes por texto (milisegundos, sin Gradle).
// La edición ya ocurrió: este hook no la impide, pero con exit 2 el stderr vuelve a Claude
// para que corrija de inmediato.
import { readFileSync } from "node:fs";
import { logHook } from "./_log.mjs";

let raw = "";
for await (const chunk of process.stdin) raw += chunk;

let payload = {};
try {
  payload = JSON.parse(raw || "{}");
} catch {
  process.exit(0);
}

const filePath = (payload.tool_input?.file_path ?? "").replace(/\\/g, "/");
if (!/\.(java|ya?ml)$/.test(filePath)) process.exit(0);

// Los invariantes son sobre el código y la configuración de los servicios.
// Un YAML de GitHub o un ejemplo dentro de la documentación pueden mencionar
// legítimamente `acknowledge-mode: auto` para decir que está prohibido.
if (/\/(\.github|docs)\//.test(filePath)) process.exit(0);

let text = "";
try {
  text = readFileSync(filePath, "utf8");
} catch {
  process.exit(0);
}

const isTest = /\/(test|integrationTest)\//.test(filePath);
const isMessagingLib = filePath.includes("common-messaging");

// [patrón, mensaje, (opcional) predicado que decide si la regla aplica a este archivo]
const RULES = [
  [/@Autowired\s+(private|protected|public)?\s*\w/, "Inyección por constructor, no por campo (@Autowired)."],
  [/acknowledge-mode:\s*auto/, "Invariante 3: el ack es manual, nunca auto."],
  [/AcknowledgeMode\.AUTO/, "Invariante 3: el ack es manual, nunca auto."],
  [/default-requeue-rejected:\s*true/, "Invariante 3: requeue infinito prohibido; el reject va al DLX."],
  [/ddl-auto:\s*(update|create|create-drop)/, "El esquema lo gobierna Flyway, no Hibernate."],
  [/jdbc:h2:|org\.h2\./, "Invariante 6: cero H2. Los tests con SQL usan Testcontainers."],
  [
    /rabbitTemplate\.(send|convertAndSend)/,
    "Invariante 1: no publiques directo al broker. Escribe en outbox_event dentro de la transacción.",
    () => !isMessagingLib && !isTest,
  ],
  [/\bdouble\b[^;\n]*(amount|price|total|money)/i, "Invariante 10: dinero en BigDecimal, nunca double."],
  [/\bfloat\b[^;\n]*(amount|price|total|money)/i, "Invariante 10: dinero en BigDecimal, nunca float."],
  [/\bLocalDateTime\b/, "Invariante 10: usa Instant u OffsetDateTime; nunca LocalDateTime sin zona."],
  [/Thread\.sleep\s*\(/, "En tests asíncronos se usa Awaitility con timeout explícito, no Thread.sleep.", () => isTest],
  [/@(Disabled|Ignore)\b/, "No se deshabilitan tests para que pase la suite. Reporta el fallo.", () => isTest],
  [
    /import\s+org\.springframework|import\s+jakarta\.persistence|import\s+com\.fasterxml/,
    "Invariante 4: domain/ no depende de Spring, JPA ni Jackson.",
    () => /\/domain\//.test(filePath),
  ],
];

const findings = RULES.filter(
  ([pattern, , applies]) => pattern.test(text) && (applies ? applies() : true)
).map(([, message]) => `- ${message}`);

if (findings.length > 0) {
  console.error(`Invariantes violados en ${filePath}:\n${findings.join("\n")}`);
  logHook("PostToolUse/check-invariants", "warn", `${findings.length} en ${filePath}: ${findings.join(" ")}`);
  process.exit(2);
}

logHook("PostToolUse/check-invariants", "ok", filePath);
process.exit(0);
