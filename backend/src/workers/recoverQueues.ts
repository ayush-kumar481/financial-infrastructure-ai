import { Queue } from "bullmq";
import { Redis } from "ioredis";
import { pool } from "../config/database.js";
import { log, logFailure } from "../observability/logger.js";
import { closeRedis } from "../utils/closeRedis.js";
import { recoverDatabaseBackedJobs } from "./eventConsumer.js";

const redisUrl = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";
const options = { maxRetriesPerRequest: null, connectTimeout: 5000, retryStrategy: (attempts: number) => Math.min(attempts * 500, 5000) };
const eventConnection = new Redis(redisUrl, options);
const deliveryConnection = new Redis(redisUrl, options);
const eventQueue = new Queue("financial-events", { connection: eventConnection });
const deliveryQueue = new Queue("webhook-deliveries", { connection: deliveryConnection });

try {
  await Promise.all([eventQueue.waitUntilReady(), deliveryQueue.waitUntilReady()]);
  const retryFailed = process.argv.includes("--retry-failed");
  const recovered = await recoverDatabaseBackedJobs(pool, eventQueue, deliveryQueue, { retryFailed });
  log("info", "queue_recovery_completed", { ...recovered, retriedFailedJobs: retryFailed });
} catch (error) {
  logFailure("queue_recovery_failed", error);
  process.exitCode = 1;
} finally {
  await Promise.all([eventQueue.close(), deliveryQueue.close()]);
  await Promise.all([closeRedis(eventConnection), closeRedis(deliveryConnection), pool.end()]);
}
