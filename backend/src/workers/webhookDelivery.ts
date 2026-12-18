import type { Pool } from "pg";
import type { Job } from "bullmq";
import { Worker } from "bullmq";
import { Redis } from "ioredis";
import { createHmac } from "node:crypto";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { pool } from "../config/database.js";
import { assertWebhookEncryptionConfiguration, decryptWebhookSecret } from "../utils/webhookSecrets.js";
import { sendWebhookRequest, type WebhookRequestOptions } from "../utils/safeWebhookRequest.js";
import { log, logFailure, throttledFailure } from "../observability/logger.js";
import { runWithContext } from "../observability/context.js";
import { registerShutdownHandlers } from "../observability/shutdown.js";
import { performance } from "node:perf_hooks";
import { closeRedis } from "../utils/closeRedis.js";

export type DeliveryJob = { id: string; correlationId?: string | null };
export const MAX_WEBHOOK_ATTEMPTS = 8;

export async function processWebhookDelivery(job: Job<DeliveryJob> | DeliveryJob, database: Pool = pool, requestOptions: WebhookRequestOptions = {}) {
  const deliveryId = "data" in job ? job.data.id : job.id;
  const result = await database.query<{ delivery_id: string; endpoint_id: string; url: string; secret_ciphertext: string; event_id: string; event_type: string; payload: unknown }>(
    `SELECT d.id delivery_id, ep.id endpoint_id, ep.url, ep.secret_ciphertext, o.id event_id, o.event_type, o.payload
     FROM webhook_deliveries d JOIN webhook_endpoints ep ON ep.id=d.endpoint_id
     JOIN outbox_events o ON o.id=d.outbox_event_id WHERE d.id=$1 AND d.status='PENDING'`, [deliveryId]);
  const delivery = result.rows[0];
  if (!delivery) return;
  const body = JSON.stringify({ id: delivery.event_id, type: delivery.event_type, data: delivery.payload });
  const signature = createHmac("sha256", decryptWebhookSecret(delivery.secret_ciphertext)).update(body).digest("hex");
  let responseStatus: number | null = null;
  try {
    responseStatus = await sendWebhookRequest(delivery.url, body, {
      "content-type": "application/json", "x-financial-signature": signature, "x-financial-event-id": delivery.event_id,
    }, requestOptions);
    if (responseStatus < 200 || responseStatus >= 300) throw new Error(`Webhook returned HTTP ${responseStatus}`);
    await database.query(`UPDATE webhook_deliveries SET status='DELIVERED', delivered_at=NOW(), attempts=attempts+1, last_status_code=$2 WHERE id=$1`, [delivery.delivery_id, responseStatus]);
  } catch (error) {
    const errorCode = typeof error === "object" && error !== null && "code" in error && typeof error.code === "string" ? error.code : undefined;
    const safeError = responseStatus !== null
      ? `Webhook returned HTTP ${responseStatus}`
      : error instanceof Error && /^(Webhook destinations must use HTTPS|Webhook destination is not publicly routable|Webhook destination resolves to a private or reserved network address|Webhook URL contains disallowed credentials or fragment|Webhook request timed out|Webhook response exceeded the 64 KB limit)$/.test(error.message)
        ? error.message
        : `Webhook network request failed (${errorCode ?? (error instanceof Error ? error.name : "unknown")})`;
    const changed = await database.query<{ attempts: number }>(
      `UPDATE webhook_deliveries SET attempts=attempts+1, last_status_code=$3, last_error=$2,
       next_attempt_at=NOW() + LEAST(attempts+1, 60) * INTERVAL '10 seconds',
       status=CASE WHEN attempts+1 >= $4 THEN 'FAILED' ELSE 'PENDING' END
       WHERE id=$1 RETURNING attempts`,
      [delivery.delivery_id, safeError, responseStatus, MAX_WEBHOOK_ATTEMPTS]);
    const tries = changed.rows[0]?.attempts ?? MAX_WEBHOOK_ATTEMPTS;
    if (tries < MAX_WEBHOOK_ATTEMPTS) throw error;
  }
}

export function startWebhookDeliveryWorker(queueName = "webhook-deliveries", redisUrl = process.env.REDIS_URL ?? "redis://127.0.0.1:6379", database: Pool = pool, requestOptions: WebhookRequestOptions = {}, manageProcessSignals = true) {
  assertWebhookEncryptionConfiguration();
  const connection = new Redis(redisUrl, { maxRetriesPerRequest: null, connectTimeout: 5000, retryStrategy: attempts => Math.min(attempts * 500, 5000) });
  const worker = new Worker<DeliveryJob>(queueName, job => {
    const jobContext = job.data.correlationId ? { correlationId: job.data.correlationId } : {};
    return runWithContext(jobContext, async () => {
      const startedAt = performance.now();
      log("info", "worker_job_started", { queue: queueName, jobId: job.id, deliveryId: job.data.id, attempt: job.attemptsMade + 1 });
      try {
        const result = await processWebhookDelivery(job, database, requestOptions);
        log("info", "worker_job_processed", { queue: queueName, jobId: job.id, deliveryId: job.data.id, status: "succeeded", durationMs: Math.round(performance.now() - startedAt) });
        return result;
      } catch (error) {
        logFailure("worker_job_processing_failed", error, { queue: queueName, jobId: job.id, deliveryId: job.data.id, attempt: job.attemptsMade + 1, durationMs: Math.round(performance.now() - startedAt) });
        throw error;
      }
    });
  }, { connection, concurrency: 10, metrics: { maxDataPoints: 1440 } });
  connection.on("error", throttledFailure("webhook_worker_redis_error", { queue: queueName }));
  worker.on("failed", (job, error) => {
    if (!job) return;
    const willRetry = job.attemptsMade < Number(job.opts.attempts ?? MAX_WEBHOOK_ATTEMPTS);
    const context = job.data.correlationId ? { correlationId: job.data.correlationId } : {};
    runWithContext(context, () => log(willRetry ? "warn" : "error", willRetry ? "worker_job_retry_scheduled" : "worker_job_terminal_failure", { queue: queueName, jobId: job.id, deliveryId: job.data.id, attempt: job.attemptsMade, errorName: error.name }));
  });
  worker.on("stalled", jobId => log("warn", "worker_job_stalled", { queue: queueName, jobId }));
  worker.on("error", error => logFailure("webhook_worker_error", error, { queue: queueName }));
  worker.on("ready", () => log("info", "worker_ready", { worker: "webhook-delivery", queue: queueName }));
  log("info", "worker_started", { worker: "webhook-delivery", queue: queueName });
  if (manageProcessSignals) registerShutdownHandlers("webhook-delivery", async () => {
      await worker.close();
      await closeRedis(connection);
      await pool.end();
    });
  return { worker, connection };
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  startWebhookDeliveryWorker();
}
