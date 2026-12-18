import type { Pool } from "pg";
import type { Queue } from "bullmq";
import { Worker, Queue as BullQueue } from "bullmq";
import { Redis } from "ioredis";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { pool } from "../config/database.js";
import { assessTransferRisk } from "../modules/risk/risk.service.js";
import { log, logFailure, throttledFailure } from "../observability/logger.js";
import { runWithContext } from "../observability/context.js";
import { registerShutdownHandlers } from "../observability/shutdown.js";
import { performance } from "node:perf_hooks";
import { closeRedis } from "../utils/closeRedis.js";

export type EventJob = { id: string; event_type: string; aggregate_type: string; aggregate_id: string; payload: unknown; correlation_id?: string | null };

export async function processFinancialEvent(job: EventJob, database: Pool, deliveryQueue: Pick<Queue, "add">, options: { endpointIds?: string[] } = {}) {
  if (job.event_type === "transfer.posted") await assessTransferRisk(job.aggregate_id);
  await database.query(
    `INSERT INTO webhook_deliveries (outbox_event_id, endpoint_id)
     SELECT $1, id FROM webhook_endpoints WHERE active=true AND ($2::uuid[] IS NULL OR id=ANY($2::uuid[]))
     ON CONFLICT (outbox_event_id, endpoint_id) DO NOTHING`, [job.id,options.endpointIds ?? null]);
  const pending = await database.query<{ id: string; next_attempt_at: Date }>(`SELECT id,next_attempt_at FROM webhook_deliveries WHERE outbox_event_id=$1 AND status='PENDING'`, [job.id]);
  const queuedIds: string[] = [];
  for (const delivery of pending.rows) {
    const queued = await deliveryQueue.add("deliver", { id: delivery.id, correlationId: job.correlation_id ?? null }, { jobId: delivery.id, delay: Math.max(0, delivery.next_attempt_at.getTime()-Date.now()), attempts: 8, backoff: { type: "exponential", delay: 10000 } });
    queuedIds.push(queued.id!);
  }
  await database.query(`UPDATE outbox_events SET consumer_processed_at=COALESCE(consumer_processed_at,NOW()) WHERE id=$1`, [job.id]);
  return queuedIds;
}

async function addRecoverableJob(queue: Queue, name: string, data: Record<string, unknown>, jobId: string, delay: number, retryFailed: boolean) {
  const existing = await queue.getJob(jobId);
  if (existing) {
    const state = await existing.getState();
    if (state !== "completed" && !(retryFailed && state === "failed")) return false;
    await existing.remove();
  }
  await queue.add(name, data, { jobId, delay, attempts: 8, backoff: { type: "exponential", delay: 10000 }, removeOnComplete: false });
  return true;
}

export async function recoverDatabaseBackedJobs(database: Pool, eventQueue: Queue, deliveryQueue: Queue, options: { retryFailed?: boolean } = {}) {
  let eventsQueued = 0;
  let eventCursor: string | null = null;
  while (true) {
    const events: { rows: EventJob[] } = await database.query<EventJob>(`SELECT id,event_type,aggregate_type,aggregate_id,payload,correlation_id
      FROM outbox_events WHERE published_at IS NOT NULL AND consumer_processed_at IS NULL
      AND ($1::uuid IS NULL OR id>$1::uuid) ORDER BY id LIMIT 500`, [eventCursor]);
    for (const event of events.rows) {
      if (await addRecoverableJob(eventQueue, event.event_type, event as unknown as Record<string, unknown>, event.id, 0, options.retryFailed === true)) eventsQueued++;
    }
    if (events.rows.length < 500) break;
    eventCursor = events.rows.at(-1)!.id;
  }

  let deliveriesQueued = 0;
  let deliveryCursor: string | null = null;
  while (true) {
    const deliveries: { rows: Array<{ id: string; correlation_id: string | null; next_attempt_at: Date }> } = await database.query<{ id: string; correlation_id: string | null; next_attempt_at: Date }>(
      `SELECT d.id,o.correlation_id,d.next_attempt_at FROM webhook_deliveries d
       JOIN outbox_events o ON o.id=d.outbox_event_id WHERE d.status='PENDING'
       AND ($1::uuid IS NULL OR d.id>$1::uuid) ORDER BY d.id LIMIT 500`, [deliveryCursor]);
    for (const delivery of deliveries.rows) {
      const delay = Math.max(0, delivery.next_attempt_at.getTime() - Date.now());
      if (await addRecoverableJob(deliveryQueue, "deliver", { id: delivery.id, correlationId: delivery.correlation_id }, delivery.id, delay, options.retryFailed === true)) deliveriesQueued++;
    }
    if (deliveries.rows.length < 500) break;
    deliveryCursor = deliveries.rows.at(-1)!.id;
  }
  return { eventsQueued, deliveriesQueued };
}

export async function startEventConsumer() {
  const redisUrl = process.env.REDIS_URL ?? "redis://127.0.0.1:6379";
  const redisOptions = { maxRetriesPerRequest: null, connectTimeout: 5000, retryStrategy: (attempts: number) => Math.min(attempts * 500, 5000) };
  const workerConnection = new Redis(redisUrl, redisOptions);
  const eventQueueConnection = new Redis(redisUrl, redisOptions);
  const deliveryQueueConnection = new Redis(redisUrl, redisOptions);
  const eventQueue = new BullQueue("financial-events", { connection: eventQueueConnection });
  const deliveries = new BullQueue("webhook-deliveries", { connection: deliveryQueueConnection });
  const worker = new Worker<EventJob>("financial-events", async job => {
    const jobContext = job.data.correlation_id ? { correlationId: job.data.correlation_id } : {};
    return runWithContext(jobContext, async () => {
      const startedAt = performance.now();
      log("info", "worker_job_started", { queue: "financial-events", jobId: job.id, eventId: job.data.id, attempt: job.attemptsMade + 1 });
      try {
        const result = await processFinancialEvent(job.data, pool, deliveries);
        log("info", "worker_job_processed", { queue: "financial-events", jobId: job.id, eventId: job.data.id, status: "succeeded", durationMs: Math.round(performance.now() - startedAt) });
        return result;
      } catch (error) {
        logFailure("worker_job_processing_failed", error, { queue: "financial-events", jobId: job.id, eventId: job.data.id, attempt: job.attemptsMade + 1, durationMs: Math.round(performance.now() - startedAt) });
        throw error;
      }
    });
  }, { connection: workerConnection, metrics: { maxDataPoints: 1440 } });
  workerConnection.on("error", throttledFailure("event_consumer_redis_error"));
  eventQueueConnection.on("error", throttledFailure("event_queue_redis_error"));
  deliveryQueueConnection.on("error", throttledFailure("delivery_queue_redis_error"));
  worker.on("failed", (job, error) => {
    if (!job) return;
    const willRetry = job.attemptsMade < Number(job.opts.attempts ?? 1);
    const context = job.data.correlation_id ? { correlationId: job.data.correlation_id } : {};
    runWithContext(context, () => log(willRetry ? "warn" : "error", willRetry ? "worker_job_retry_scheduled" : "worker_job_terminal_failure", { queue: "financial-events", jobId: job.id, eventId: job.data.id, attempt: job.attemptsMade, errorName: error.name }));
  });
  worker.on("stalled", jobId => log("warn", "worker_job_stalled", { queue: "financial-events", jobId }));
  worker.on("error", error => logFailure("event_consumer_worker_error", error));
  worker.on("ready", () => log("info", "worker_ready", { worker: "event-consumer", queue: "financial-events" }));
  log("info", "worker_started", { worker: "event-consumer", queue: "financial-events" });
  await Promise.all([worker.waitUntilReady(), eventQueue.waitUntilReady(), deliveries.waitUntilReady()]);
  let recoveryInFlight: Promise<void> | undefined;
  const recover = () => {
    if (recoveryInFlight) return recoveryInFlight;
    recoveryInFlight = recoverDatabaseBackedJobs(pool, eventQueue, deliveries).then(counts => {
      if (counts.eventsQueued || counts.deliveriesQueued) log("warn", "database_backed_jobs_requeued", counts);
    }).catch(error => logFailure("database_backed_job_recovery_failed", error)).finally(() => { recoveryInFlight = undefined; });
    return recoveryInFlight;
  };
  await recover();
  const recoveryTimer = setInterval(() => void recover(), 30000);
  registerShutdownHandlers("event-consumer", async () => {
    clearInterval(recoveryTimer);
    await recoveryInFlight;
    await worker.close();
    await eventQueue.close();
    await deliveries.close();
    await Promise.all([workerConnection, eventQueueConnection, deliveryQueueConnection].map(closeRedis));
    await pool.end();
  });
  return { worker, eventQueue, deliveries, connections: [workerConnection, eventQueueConnection, deliveryQueueConnection], recover };
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  await startEventConsumer();
}
