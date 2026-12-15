import "dotenv/config";
import { Pool } from "pg";

function requiredEnv(name: string): string {
  const value = process.env[name];

  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }

  return value;
}

export const pool = new Pool({
  host: requiredEnv("DB_HOST"),
  port: Number(requiredEnv("DB_PORT")),
  user: requiredEnv("DB_USER"),
  password: requiredEnv("DB_PASSWORD"),
  database: requiredEnv("DB_NAME"),
});

pool.on("connect", () => {
  console.log("Connected To PostgreSQL");
});

pool.on("error", (error: Error) => {
  console.error("PostrgreSQL connection failed: ", error);
});
