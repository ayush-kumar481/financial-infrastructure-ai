import type { Redis } from "ioredis";

export async function closeRedis(connection: Redis) {
  if (connection.status === "end") return;
  try {
    await connection.quit();
  } catch {
    connection.disconnect();
  }
}
