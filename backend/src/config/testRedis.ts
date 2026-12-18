import "dotenv/config";

function redisTarget(value: string, variable: string) {
  let url: URL;
  try { url = new URL(value); } catch { throw new Error(`${variable} must be a valid Redis URL`); }
  if (url.protocol !== "redis:" && url.protocol !== "rediss:") throw new Error(`${variable} must use redis:// or rediss://`);
  const host = url.hostname.toLowerCase() === "localhost" ? "127.0.0.1" : url.hostname.toLowerCase();
  const port = url.port || "6379";
  const database = url.pathname.replace(/^\//, "") || "0";
  return { host, port, database };
}

const testUrl = process.env.TEST_REDIS_URL;
if (!testUrl?.trim()) throw new Error("TEST_REDIS_URL is required for outbox integration tests; no development Redis fallback is allowed.");
const testTarget = redisTarget(testUrl, "TEST_REDIS_URL");
const developmentTarget = redisTarget(process.env.REDIS_URL ?? "redis://127.0.0.1:6379", "REDIS_URL");
if (testTarget.host === developmentTarget.host && testTarget.port === developmentTarget.port && testTarget.database === developmentTarget.database) {
  throw new Error("Unsafe outbox-test Redis configuration: TEST_REDIS_URL targets the configured development Redis instance/database.");
}

export const testRedisUrl = testUrl;
