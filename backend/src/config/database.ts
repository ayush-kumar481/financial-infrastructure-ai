import "dotenv/config";
import { Pool } from "pg";
import { log } from "../observability/logger.js";

function requiredEnv(name: string): string {
  const value = process.env[name];

  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }

  return value;
}

export const pool = process.env.NODE_ENV === "test"
  ? (await import("./testDatabase.js")).testPool
  : createApplicationPool();

function createApplicationPool() {
  const port = Number(requiredEnv("DB_PORT"));
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("DB_PORT must be an integer from 1 to 65535");
  const sslSetting = process.env.DB_SSL ?? "false";
  if (sslSetting !== "true" && sslSetting !== "false") throw new Error("DB_SSL must be 'true' or 'false'");
  return new Pool({
    host: requiredEnv("DB_HOST"),
    port,
    user: requiredEnv("DB_USER"),
    password: requiredEnv("DB_PASSWORD"),
    database: requiredEnv("DB_NAME"),
    ...(sslSetting === "true" ? { ssl: { rejectUnauthorized: true } } : {}),
    max: 10,
    connectionTimeoutMillis: 5000,
    idleTimeoutMillis: 30000,
  });
}

pool.on("error", (error: Error) => {
  const code = "code" in error && typeof error.code === "string" ? error.code : "unknown";
  log("error", "postgres_pool_error", { errorCode: code });
});
