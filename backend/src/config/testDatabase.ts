import "dotenv/config";
import { Pool } from "pg";

function targetFromUrl(value: string, variable: string) {
  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch {
    throw new Error(`${variable} must be a valid PostgreSQL connection URL`);
  }
  if (parsed.protocol !== "postgres:" && parsed.protocol !== "postgresql:") {
    throw new Error(`${variable} must use the postgres:// or postgresql:// scheme`);
  }
  const host = parsed.hostname.toLowerCase() === "localhost" ? "127.0.0.1" : parsed.hostname.toLowerCase();
  const port = parsed.port || "5432";
  const database = decodeURIComponent(parsed.pathname.replace(/^\//, ""));
  if (!host || !database) throw new Error(`${variable} must include a PostgreSQL host and database name`);
  return { host, port, database };
}

const testUrl = process.env.TEST_DATABASE_URL;
if (!testUrl?.trim()) {
  throw new Error("TEST_DATABASE_URL is required for integration tests. Configure a dedicated test database; no development database fallback is allowed.");
}

const testTarget = targetFromUrl(testUrl, "TEST_DATABASE_URL");
const developmentUrl = process.env.DATABASE_URL;
if (developmentUrl?.trim()) {
  const developmentTarget = targetFromUrl(developmentUrl, "DATABASE_URL");
  if (testTarget.host === developmentTarget.host && testTarget.port === developmentTarget.port && testTarget.database === developmentTarget.database) {
    throw new Error("Unsafe integration-test database configuration: TEST_DATABASE_URL targets the same database as DATABASE_URL.");
  }
}

const configuredHost = process.env.DB_HOST?.trim().toLowerCase();
const normalizedConfiguredHost = configuredHost === "localhost" ? "127.0.0.1" : configuredHost;
const configuredPort = process.env.DB_PORT?.trim() || "5432";
const configuredDatabase = process.env.DB_NAME?.trim();
if (
  normalizedConfiguredHost && configuredDatabase &&
  testTarget.host === normalizedConfiguredHost &&
  testTarget.port === configuredPort &&
  testTarget.database === configuredDatabase
) {
  throw new Error("Unsafe integration-test database configuration: TEST_DATABASE_URL targets the configured development database (DB_HOST/DB_PORT/DB_NAME).");
}

export const testPool = new Pool({ connectionString: testUrl, allowExitOnIdle: true });
testPool.on("error", (error: Error) => console.error("Integration-test PostgreSQL pool error:", error));
