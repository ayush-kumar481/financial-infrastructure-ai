import { currentContext } from "./context.js";

export type LogLevel = "debug" | "info" | "warn" | "error";
const blockedKey = /(authorization|token|secret|password|credential|payload|body|databaseurl|connectionstring|sql|query|webhookurl)/i;
const priority: Record<LogLevel, number> = { debug: 10, info: 20, warn: 30, error: 40 };
const configuredLevel = (process.env.LOG_LEVEL ?? "info").toLowerCase() as LogLevel;
const threshold = priority[configuredLevel] ?? priority.info;

function safeFields(fields: Record<string, unknown>) {
  const safe: Record<string, string | number | boolean | null> = {};
  for (const [key, value] of Object.entries(fields)) {
    if (blockedKey.test(key)) continue;
    if (typeof value === "string") safe[key] = value.slice(0, 256);
    else if (typeof value === "number" && Number.isFinite(value)) safe[key] = value;
    else if (typeof value === "boolean" || value === null) safe[key] = value;
  }
  return safe;
}

export function log(level: LogLevel, event: string, fields: Record<string, unknown> = {}) {
  if (priority[level] < threshold) return;
  const context = currentContext();
  const entry = {
    timestamp: new Date().toISOString(),
    level,
    service: process.env.SERVICE_NAME ?? "financial-infrastructure",
    event,
    ...(context.requestId ? { requestId: context.requestId } : {}),
    ...(context.correlationId ? { correlationId: context.correlationId } : {}),
    ...safeFields(fields),
  };
  const line = JSON.stringify(entry);
  if (level === "error") console.error(line);
  else console.log(line);
}

export function logFailure(event: string, error: unknown, fields: Record<string, unknown> = {}) {
  const errorName = error instanceof Error ? error.name : "UnknownError";
  const errorCode = typeof error === "object" && error !== null && "code" in error && typeof error.code === "string" ? error.code : undefined;
  log("error", event, { ...fields, errorName, ...(errorCode ? { errorCode } : {}) });
}

export function throttledFailure(event: string, fields: Record<string, unknown> = {}, intervalMs = 30000) {
  let lastLoggedAt = 0;
  let suppressed = 0;
  return (error: unknown) => {
    const now = Date.now();
    if (now - lastLoggedAt < intervalMs) { suppressed++; return; }
    logFailure(event, error, { ...fields, suppressedErrors: suppressed });
    suppressed = 0;
    lastLoggedAt = now;
  };
}
