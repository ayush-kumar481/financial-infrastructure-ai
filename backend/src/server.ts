import { transferIdempotently, getLedgerAccountBalance, postJournalTransaction, PostingError, TransferError } from "./modules/ledger/ledger.service.js";
import { pool } from "./config/database.js";
import { addSettlementRecord, runReconciliation } from "./modules/reconciliation/reconciliation.service.js";
import { assessTransferRisk, listPendingRiskReviews, resolveRiskReview } from "./modules/risk/risk.service.js";
import express from "express";
import { Redis } from "ioredis";
import { Queue } from "bullmq";
import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import helmet from "helmet";
import { rateLimit } from "express-rate-limit";
import { requireRole } from "./middleware/authorization.js";
import { encryptWebhookSecret } from "./utils/webhookSecrets.js";
import { validateWebhookDestination } from "./utils/safeWebhookRequest.js";
import { runWithContext } from "./observability/context.js";
import { log, logFailure, throttledFailure } from "./observability/logger.js";
import { httpMetricSnapshot, recordHttpRequest } from "./observability/metrics.js";

export const app = express();
const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

function isValidTimestamp(value: unknown): value is string {
  if (typeof value !== "string") return false;
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d{1,3})?(?:Z|([+-])(\d{2}):(\d{2}))$/.exec(value);
  if (!match || !Number.isFinite(Date.parse(value))) return false;
  const [, year, month, day, hour, minute, second, , offsetHour, offsetMinute] = match;
  const date = new Date(Date.UTC(Number(year), Number(month) - 1, Number(day)));
  return date.getUTCFullYear() === Number(year) && date.getUTCMonth() === Number(month) - 1 && date.getUTCDate() === Number(day) &&
    Number(hour) <= 23 && Number(minute) <= 59 && Number(second) <= 59 &&
    (!offsetHour || (Number(offsetHour) <= 14 && Number(offsetMinute) <= 59 && (Number(offsetHour) < 14 || Number(offsetMinute) === 0)));
}

const redisHealth = new Redis(process.env.REDIS_URL ?? "redis://127.0.0.1:6379", { lazyConnect: true, maxRetriesPerRequest: 1, connectTimeout: 1000, retryStrategy: attempts => Math.min(attempts * 200, 2000) });
let shuttingDown = false;
let lastReadinessState: boolean | undefined;

redisHealth.on("error", throttledFailure("redis_health_connection_error"));

app.use((req, res, next) => {
  const receivedId = req.header("x-request-id") ?? "";
  const requestId = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(receivedId) ? receivedId : randomUUID();
  const startedAt = performance.now();
  res.setHeader("x-request-id", requestId);
  runWithContext({ requestId, correlationId: requestId }, () => {
    res.on("finish", () => {
      const route = req.route ? `${req.baseUrl}${typeof req.route.path === "string" ? req.route.path : "unmatched"}` : "unmatched";
      const durationMs = Math.round(performance.now() - startedAt);
      recordHttpRequest(req.method, route, res.statusCode, durationMs);
      log("info", "http_request_completed", { method: req.method, route, statusCode: res.statusCode, durationMs });
    });
    next();
  });
});

app.disable("x-powered-by");
app.use(helmet());
app.use("/api/v1", rateLimit({ windowMs: 60_000, limit: 120, standardHeaders: true, legacyHeaders: false }));
app.use(express.json({ limit: "100kb", strict: true }));

app.get("/health/live", (_req, res) => {
  res.status(shuttingDown ? 503 : 200).json({ status: shuttingDown ? "shutting_down" : "alive" });
});

app.get("/health/db", async (_req, res) => {
  try {
    await pool.query("SELECT 1");

    res.status(200).json({ status: "OK", database: "connected" });
  } catch (error) {
    logFailure("database_health_check_failed", error);

    res.status(500).json({
      status: "Error",
      message: "Disconnected",
    });
  }
});
app.get("/health/ready", async (_req, res) => {
  if (shuttingDown) { res.status(503).json({ status: "not_ready" }); return; }
  const [database, redis] = await Promise.allSettled([
    pool.query("SELECT 1"),
    (async () => { if (redisHealth.status === "wait") await redisHealth.connect(); return redisHealth.ping(); })(),
  ]);
  const ready = database.status === "fulfilled" && redis.status === "fulfilled";
  if (ready !== lastReadinessState) {
    lastReadinessState = ready;
    log(ready ? "info" : "warn", ready ? "service_readiness_recovered" : "service_readiness_degraded", {
      postgresReady: database.status === "fulfilled",
      redisReady: redis.status === "fulfilled",
    });
  }
  res.status(ready ? 200 : 503).json({ status: ready ? "ready" : "not_ready" });
});

app.get("/api/v1", (_req, res) => {
  res.status(200).json({
    application: "Financial Infrastructure API",
    version: "1.0.0",
    status: "running",
  });
});

app.post("/api/v1/journal-transactions/:id/post", requireRole("operator"), async (req, res) => {
  if (!uuidPattern.test(req.params.id ?? "")) { res.status(400).json({ message: "A valid journal UUID is required" }); return; }
  try {
    const result = await postJournalTransaction(req.params.id);
    log("info", "journal_transaction_posted", { journalTransactionId: req.params.id });
    res.status(200).json({ message: "Journal transaction posted", data: result });
  } catch (error) {
    if (error instanceof PostingError) {
      const status = error.message === "Journal transaction not found" ? 404 : 409;
      res.status(status).json({ message: error.message });
      return;
    }
    logFailure("journal_posting_failed", error);
    res.status(500).json({ message: "Journal transaction could not be posted" });
  }
});

app.get("/api/v1/ledger-accounts/:id/balance", requireRole("operator"), async (req, res) => {
  if (!uuidPattern.test(req.params.id ?? "")) { res.status(400).json({ message: "A valid ledger-account UUID is required" }); return; }
  try {
    const balance = await getLedgerAccountBalance(req.params.id);
    log("info", "ledger_balance_read", { ledgerAccountId: req.params.id });
    res.status(200).json({ data: balance });
  } catch (error) {
    if (error instanceof PostingError) {
      res.status(404).json({ message: error.message });
      return;
    }
    logFailure("balance_query_failed", error);
    res.status(500).json({ message: "Balance could not be loaded" });
  }
});

app.post("/api/v1/transfers", requireRole("operator"), async (req, res) => {
  const { sourceAccountNumber, destinationAccountNumber, amountMinor, currency } = req.body ?? {};
  if (
    typeof sourceAccountNumber !== "string" || !/^[A-Za-z0-9_-]{1,64}$/.test(sourceAccountNumber) ||
    typeof destinationAccountNumber !== "string" || !/^[A-Za-z0-9_-]{1,64}$/.test(destinationAccountNumber) ||
    typeof amountMinor !== "string" || !/^[1-9][0-9]{0,17}$/.test(amountMinor) ||
    typeof currency !== "string" || !/^[A-Z]{3}$/.test(currency)
  ) {
    res.status(400).json({ message: "Provide sourceAccountNumber, destinationAccountNumber, positive amountMinor as a string, and 3-letter currency" });
    return;
  }
  const key = req.header("Idempotency-Key");
  if (!key || key.length > 255 || !/^[\x21-\x7E]+$/.test(key)) {
    res.status(400).json({ message: "A valid Idempotency-Key header is required" });
    return;
  }
  try {
    const result = await transferIdempotently({ sourceAccountNumber, destinationAccountNumber, amountMinor, currency }, key);
    log("info", "transfer_request_completed", { transactionId: result.body.id, replayed: result.replayed, statusCode: result.status });
    res.status(result.status).json({ data: result.body, replayed: result.replayed });
  } catch (error) {
    if (error instanceof TransferError) {
      if (error.message.startsWith("IDEMPOTENCY_KEY_EXPIRED:")) {
        res.status(409).json({ code: "IDEMPOTENCY_KEY_EXPIRED", resourceId: error.message.split(":")[1] });
      } else {
        res.status(error.statusCode).json({ message: error.message });
      }
      return;
    }
    logFailure("transfer_failed", error);
    res.status(500).json({ message: "Transfer could not be completed" });
  }
});

app.post("/api/v1/settlements", requireRole("operator"), async (req, res) => {
  const { externalReference, currency, direction, amountMinor, settledAt } = req.body ?? {};
  if (typeof externalReference !== "string" || !externalReference.trim() || externalReference.length > 120 ||
      typeof currency !== "string" || !/^[A-Z]{3}$/.test(currency) ||
      !["DEBIT", "CREDIT"].includes(direction) || typeof amountMinor !== "string" || !/^[1-9][0-9]{0,17}$/.test(amountMinor) ||
      !isValidTimestamp(settledAt)) {
    res.status(400).json({ message: "Invalid settlement record" }); return;
  }
  try {
    const result = await addSettlementRecord({ externalReference, currency, direction, amountMinor, settledAt });
    log("info", "settlement_record_imported", { settlementId: result.id });
    res.status(201).json({ data: result });
  }
  catch (error) { logFailure("settlement_import_failed", error); res.status(409).json({ message: "Settlement reference already exists or record is invalid" }); }
});

app.post("/api/v1/webhook-endpoints", requireRole("operator"), rateLimit({ windowMs: 60_000, limit: 20, standardHeaders: true, legacyHeaders: false }), async (req, res) => {
  const { url, secret } = req.body ?? {};
  let parsed: URL | undefined;
  if (typeof url === "string" && url.length <= 2048) try { parsed = new URL(url); } catch { /* invalid URL */ }
  if (!parsed || parsed.protocol !== "https:" || parsed.username || parsed.password || parsed.hash || typeof secret !== "string" || secret.length < 16 || secret.length > 255) {
    res.status(400).json({ message: "Provide a public HTTPS URL and a secret of 16 to 255 characters" }); return;
  }
  try {
    const validated = await validateWebhookDestination(parsed.toString());
    const encryptedSecret = encryptWebhookSecret(secret);
    const result = await pool.query(`INSERT INTO webhook_endpoints(url,secret_ciphertext) VALUES($1,$2) RETURNING id,url,active,created_at`, [validated.url.toString(),encryptedSecret]);
    res.status(201).json({ data: result.rows[0] });
  } catch (error) {
    if (error instanceof TypeError || (error instanceof Error && /Webhook destination|Webhook URL/.test(error.message))) {
      res.status(400).json({ message: "Webhook destination is not allowed" }); return;
    }
    logFailure("webhook_registration_failed", error);
    res.status(500).json({ message: "Webhook endpoint could not be registered" });
  }
});

app.post("/api/v1/reconciliation/runs", requireRole("operator"), async (req, res) => {
  const { periodStart, periodEnd } = req.body ?? {};
  if (!isValidTimestamp(periodStart) || !isValidTimestamp(periodEnd) || Date.parse(periodStart) >= Date.parse(periodEnd) || Date.parse(periodEnd) - Date.parse(periodStart) > 366 * 24 * 60 * 60 * 1000) {
    res.status(400).json({ message: "Provide a valid non-empty reconciliation period" }); return;
  }
  try {
    const result = await runReconciliation(periodStart, periodEnd);
    log("info", "reconciliation_completed", { reconciliationId: result.id, status: result.status, mismatchCount: result.mismatches.length });
    res.status(201).json({ data: result });
  }
  catch (error) { logFailure("reconciliation_failed", error); res.status(500).json({ message: "Reconciliation could not be completed" }); }
});

app.get("/api/v1/risk/reviews", requireRole("reviewer"), async (_req, res) => {
  try { res.json({ data: await listPendingRiskReviews() }); }
  catch (error) { logFailure("risk_queue_load_failed", error); res.status(500).json({ message: "Review queue unavailable" }); }
});

app.post("/api/v1/risk/assessments/:transactionId", requireRole("operator"), async (req, res) => {
  if (!uuidPattern.test(req.params.transactionId ?? "")) { res.status(400).json({ message: "A valid transaction UUID is required" }); return; }
  try {
    const result = await assessTransferRisk(req.params.transactionId);
    log("info", "risk_assessment_completed", { transactionId: result.transactionId, assessmentId: result.assessmentId, decision: result.decision });
    res.status(201).json({ data: result });
  }
  catch (error) { if (error instanceof Error && error.message === "Transfer transaction not found") { res.status(404).json({ message: error.message }); return; }
    logFailure("risk_assessment_failed", error); res.status(500).json({ message: "Risk assessment failed" }); }
});

app.post("/api/v1/risk/reviews/:id/resolve", requireRole("reviewer"), async (req, res) => {
  if (!uuidPattern.test(req.params.id ?? "")) { res.status(400).json({ message: "A valid review UUID is required" }); return; }
  const { outcome, notes = "" } = req.body ?? {};
  if (!["APPROVE", "DECLINE"].includes(outcome) || typeof notes !== "string" || notes.length > 1000) {
    res.status(400).json({ message: "Provide an APPROVE/DECLINE outcome and optional notes up to 1000 characters" }); return;
  }
  try {
    const result = await resolveRiskReview(req.params.id, String(res.locals.apiPrincipal), outcome, notes);
    if (!result) { res.status(404).json({ message: "Pending review not found" }); return; }
    log("info", "risk_review_resolved", { reviewId: result.id, outcome: result.outcome, reviewer: String(res.locals.apiPrincipal) });
    res.json({ data: result });
  } catch (error) { logFailure("risk_review_resolution_failed", error); res.status(500).json({ message: "Review could not be resolved" }); }
});

async function queueMetrics(queueName: string) {
  const connection = new Redis(process.env.REDIS_URL ?? "redis://127.0.0.1:6379", { maxRetriesPerRequest: null, connectTimeout: 1000, retryStrategy: () => null });
  connection.on("error", error => logFailure("metrics_redis_error", error, { queue: queueName }));
  const queue = new Queue(queueName, { connection });
  try {
    await queue.waitUntilReady();
    const [states, completed, failed] = await Promise.all([
      queue.getJobCounts("waiting", "active", "delayed", "failed", "completed"),
      queue.getMetrics("completed", 0, 59),
      queue.getMetrics("failed", 0, 59),
    ]);
    return {
      states,
      completedPerMinuteLastHour: completed.data,
      failedPerMinuteLastHour: failed.data,
    };
  } finally {
    await queue.close().catch(() => undefined);
    if (connection.status !== "end") await connection.quit().catch(() => connection.disconnect());
  }
}

app.get("/metrics", requireRole("operator"), async (_req, res) => {
  try {
    const [outbox, deliveries, reviews, eventQueue, webhookQueue] = await Promise.all([
      pool.query<{ pending: number; oldestPendingSeconds: number }>(`SELECT COUNT(*) FILTER (WHERE published_at IS NULL)::int pending,
        COALESCE(EXTRACT(EPOCH FROM (NOW()-MIN(created_at) FILTER (WHERE published_at IS NULL))),0)::int "oldestPendingSeconds" FROM outbox_events`),
      pool.query<{ status: string; count: number }>(`SELECT status,COUNT(*)::int count FROM webhook_deliveries GROUP BY status`),
      pool.query<{ pending: number }>(`SELECT COUNT(*)::int pending FROM risk_reviews WHERE status='PENDING'`),
      queueMetrics("financial-events"),
      queueMetrics("webhook-deliveries"),
    ]);
    res.json({
      uptimeSeconds: Math.floor(process.uptime()),
      httpRequests: httpMetricSnapshot(),
      postgresPool: { total: pool.totalCount, idle: pool.idleCount, waiting: pool.waitingCount },
      outbox: outbox.rows[0],
      webhookDeliveries: Object.fromEntries(deliveries.rows.map(row => [row.status.toLowerCase(), row.count])),
      pendingRiskReviews: reviews.rows[0]?.pending ?? 0,
      queues: { financialEvents: eventQueue, webhookDeliveries: webhookQueue },
    });
  } catch (error) {
    logFailure("metrics_collection_failed", error);
    res.status(503).json({ status: "metrics_unavailable" });
  }
});

app.use((req, res) => {
  res.status(404).json({ code: "NOT_FOUND", message: "Route not found" });
});

app.use((error: unknown, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
  const parserError = error as { type?: string; status?: number };
  if (parserError.type === "entity.too.large" || parserError.status === 413) {
    res.status(413).json({ code: "REQUEST_TOO_LARGE", message: "JSON request body exceeds the 100 KB limit" }); return;
  }
  if (parserError.type === "entity.parse.failed" || parserError.status === 400) {
    res.status(400).json({ code: "INVALID_JSON", message: "Request body must contain valid JSON" }); return;
  }
  logFailure("unhandled_request_error", error);
  res.status(500).json({ code: "INTERNAL_ERROR", message: "Request could not be completed" });
});

export function setShuttingDown(value: boolean) {
  shuttingDown = value;
}

export async function closeHealthDependencies() {
  if (redisHealth.status !== "end") await redisHealth.quit().catch(() => redisHealth.disconnect());
}
