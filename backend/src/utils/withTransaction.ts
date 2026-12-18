import type { Pool, PoolClient } from "pg";
import { pool } from "../config/database.js";
import { logFailure } from "../observability/logger.js";

export async function withTransaction<T>(
  callback: (client: PoolClient) => Promise<T>,
  databasePool: Pool = pool,
): Promise<T> {
  const client = await databasePool.connect();

  let transactionStarted = false;
  let connectionError: Error | undefined;

  try {
    await client.query("BEGIN");
    transactionStarted = true;

    const result = await callback(client);

    await client.query("COMMIT");
    transactionStarted = false;

    return result;
  } catch (error) {
    if (transactionStarted) {
      try {
        await client.query("ROLLBACK");
      } catch (rollbackError) {
        logFailure("database_rollback_failed", rollbackError);

        connectionError =
          rollbackError instanceof Error
            ? rollbackError
            : new Error("Database rollback failed");
      }
    }

    throw error;
  } finally {
    client.release(connectionError);
  }
}
