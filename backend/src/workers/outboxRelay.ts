import type { Pool } from "pg";
import type { Queue } from "bullmq";
import { Queue as BullQueue } from "bullmq";
import { Redis } from "ioredis";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { pool } from "../config/database.js";
import { log, logFailure, throttledFailure } from "../observability/logger.js";
import { registerShutdownHandlers } from "../observability/shutdown.js";
import { runWithContext } from "../observability/context.js";
import { performance } from "node:perf_hooks";
import { closeRedis } from "../utils/closeRedis.js";

type OutboxEvent = { id: string; event_type: string; aggregate_type: string; aggregate_id: string; payload: unknown; correlation_id: string | null };
type RelayHooks = { eventIds?: string[]; afterSelect?: () => Promise<void>; afterClaim?: () => Promise<void>; afterEnqueue?: (event: OutboxEvent) => Promise<void> };

export async function relayOutboxBatch(database: Pool, queue: Pick<Queue, "add">, hooks: RelayHooks = {}) {
  await database.query(`UPDATE idempotency_keys SET response_status=NULL,response_body=NULL
    WHERE response_expires_at <= NOW() AND response_body IS NOT NULL`);
  const client = await database.connect();
  let events: OutboxEvent[];
  try {
    await client.query("BEGIN");
    const result = await client.query<OutboxEvent>(
      `SELECT id, event_type, aggregate_type, aggregate_id, payload, correlation_id
       FROM outbox_events
       WHERE published_at IS NULL AND available_at <= NOW()
         AND (locked_until IS NULL OR locked_until < NOW())
         AND ($1::uuid[] IS NULL OR id=ANY($1::uuid[]))
       ORDER BY created_at
       FOR UPDATE SKIP LOCKED LIMIT 50`,
      [hooks.eventIds ?? null],
    );
    events = result.rows;
    await hooks.afterSelect?.();
    for (const event of events) {
      await client.query(`UPDATE outbox_events SET locked_until=NOW() + INTERVAL '30 seconds', attempts=attempts+1 WHERE id=$1`, [event.id]);
    }
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK").catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }

  await hooks.afterClaim?.();
  let published = 0;
  for (const event of events) {
    await runWithContext(event.correlation_id ? { correlationId: event.correlation_id } : {}, async () => {
      const publishStartedAt = performance.now();
      try {
        await queue.add(event.event_type, event, { jobId: event.id, attempts: 8, backoff: { type: "exponential", delay: 1000 }, removeOnComplete: false });
      } catch (error) {
        const errorCode = typeof error === "object" && error !== null && "code" in error && typeof error.code === "string" ? error.code : error instanceof Error ? error.name : "unknown";
        await database.query(`UPDATE outbox_events SET locked_until=NULL, available_at=NOW() + LEAST(attempts, 60) * INTERVAL '5 seconds', last_error=$2 WHERE id=$1`, [event.id, `Queue publish failed (${errorCode})`]);
        logFailure("outbox_event_publish_failed", error, { eventId: event.id, eventType: event.event_type });
        return;
      }

      // A crash here intentionally leaves the committed lease in place. A later relay
      // retries with the same BullMQ jobId, so queue insertion remains deduplicated.
      await hooks.afterEnqueue?.(event);
      await database.query(`UPDATE outbox_events SET published_at=NOW(), locked_until=NULL, last_error=NULL WHERE id=$1`, [event.id]);
      published++;
      log("info", "outbox_event_published", { eventId: event.id, eventType: event.event_type, durationMs: Math.round(performance.now() - publishStartedAt) });
    });
  }
  return { claimed: events.length, published };
}

export async function startRelayWorker() {
  const redis = new Redis(process.env.REDIS_URL ?? "redis://127.0.0.1:6379", { maxRetriesPerRequest: null, connectTimeout: 5000, retryStrategy: attempts => Math.min(attempts * 500, 5000) });
  const queue = new BullQueue("financial-events", { connection: redis });
  redis.on("error", throttledFailure("outbox_redis_error"));
  log("info", "worker_started", { worker: "outbox-relay", queue: "financial-events" });
  let activeBatch: Promise<unknown> | undefined;
  const timer = setInterval(() => {
    if (activeBatch) return;
    activeBatch = relayOutboxBatch(pool, queue).catch(error => logFailure("outbox_batch_failed", error)).finally(() => { activeBatch = undefined; });
  }, 1000);
  registerShutdownHandlers("outbox-relay", async () => {
    clearInterval(timer);
    await activeBatch;
    await queue.close();
    await closeRedis(redis);
    await pool.end();
  });
  return { queue, redis, stop: async () => { clearInterval(timer); await activeBatch; await queue.close(); await closeRedis(redis); } };
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  await startRelayWorker();
}
